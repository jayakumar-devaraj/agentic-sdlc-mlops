# 0006: A drift episode has one correlation id, not one per detection

Date: 2026-07-28
Status: Accepted

## Context

Found while building the seeded end-to-end test that drives telemetry through to a published
`drift-detected` event - the seam neither repository's own tests reach.

`agentic-sdlc-control-plane` treats `correlation_id` as the run id and the LangGraph thread id, and
skips a trigger whose run its checkpointer already holds. Its consumer states the property it
relies on:

> thread_id == run_id == the producer's correlation_id, which it derives **deterministically from
> the drift condition**. A redelivery of the same condition therefore arrives with a run_id already
> in the checkpointer.

Its `ADR 0005` leans on the same thing as one of three arguments bounding a loss window:

> drift is a recurring condition: the producer derives each event's correlation id deterministically
> from the drift condition itself, so if the condition persists the next detection arrives with the
> same run id and starts the run that was lost.

This repository is that producer, and it did this:

```python
correlation_id=str(uuid4()),
```

A fresh random id on every detection. So:

- **Deduplication never happened.** Detection runs every 60 seconds. An unresolved regression
  produced a *new* run per interval - each cloning a repository, walking the graph, and parking at
  a human gate for someone to answer.
- **The recovery property was never real.** ADR 0005's third mitigation - a lost trigger being
  re-started by the next detection of the same condition - could not work, because the next
  detection carried an id nothing had seen.

Visible in the broker's own history: two `drift-detected` events at `19:52:23` and `19:53:23`,
consecutive check intervals, identical `sample_size`, different correlation ids. One condition, two
runs.

Neither repository's tests could catch this. Each was internally consistent, and the contract
between them lived in a comment in the other one. This repo tested that `build_envelope` produced a
valid envelope, which it did; the control plane tested that a redelivered *message* was a no-op,
which it was. Nothing tested that a re-*detection* was.

## Decision

`correlation_id` identifies a drift **episode**, derived from the condition rather than generated:

```python
bucket = int(at.timestamp() // DRIFT_EPISODE_WINDOW.total_seconds())
digest = sha256(f"{service}|{metric_name}|{bucket}").hexdigest()
return f"drift-{service}-{metric_name}-{digest[:12]}"
```

Reproducible from the condition alone, by anyone, with no state held in this process - which
matters because the moment the id most needs to line up is after a restart, when in-memory state
would be gone.

`DRIFT_EPISODE_WINDOW` is one hour. That is a judgement about human latency rather than a
measurement: a gate takes minutes to hours to answer, so re-raising the same condition faster than
that produces work nobody can act on. `event_id` remains per-message - a redelivery and a
re-detection are different things, and only the first should look identical.

## Consequences

An unresolved regression produces at most one run per episode window per service and metric, rather
than one per minute. The control plane's existing deduplication does the work; nothing changes
there.

**With one boundary, found by watching it run rather than by reasoning about it.** That
deduplication asks the checkpointer whether the run is already known, so it only applies once a run
has got far enough to be checkpointed. A run that fails *before* that - a clone failure, say - is
absent from the checkpointer, so the next detection carrying the same id starts it again. Observed
directly: two detections a minute apart, one correlation id, two clone attempts, because the target
repository was outside the PAT's scope and neither attempt ever reached a checkpoint.

That is right for a transient failure and wrong for a permanent one, and this change does not
address it: a repository that can never be cloned is retried every check interval regardless of the
id. Bounding that belongs with the control plane, which is the side that knows a run failed and
why - most likely by treating a recent terminal `clone_failed` for the same run id as a reason not
to start again immediately. Recorded here rather than fixed here, because the fix does not live in
this repository.

ADR 0005's recovery property is now true rather than assumed: a lost trigger is re-started by the
next detection within the same window, because that detection carries the same id.

The window boundary is a real edge. Two detections seconds apart but either side of an hour
boundary get different ids, so a persisting condition can produce a second run at the turn of the
hour. That is bounded and visible, and it is the price of deriving the id from the condition
instead of tracking episode start times in memory.

Run ids are now readable - `drift-{service}-{metric}-{digest}` rather than an opaque UUID - which
also means the control plane's workspace directory names say what a run is for.

The wider lesson is about where a contract lives. This one was written down, accurately, in prose,
in the consuming repository - and prose in another repository is not a constraint on this one. The
shared `agentic-events` package is where the platform's contracts are enforced, and it has nothing
to say about how `correlation_id` is *derived*, only that it is a string. Anything the envelope
cannot express has to be asserted by a test on the producing side, which is what now exists.
