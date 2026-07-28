# 0007: Read a newly discovered topic from the beginning

Date: 2026-07-28
Status: Accepted

## Context

Telemetry was disappearing. 520 events were published to a new topic, the consumer group showed all
520 consumed with zero lag, no errors appeared in the logs, and none of the rows were in DuckDB.

The first hypothesis was a durability gap: Kafka offsets committed on a timer while DuckDB had not
persisted the writes, with an unclean container stop losing them. It was wrong, and worth recording
as wrong because it was plausible enough to have been fixed instead of investigated - a periodic
`CHECKPOINT` would have looked like a fix and changed nothing.

What the experiments actually showed:

| Batch | Published | Ingested |
|---|---|---|
| 300 | to a topic **before** pattern subscription discovered it | **0** |
| 50 | to that **same topic**, once its partitions were assigned | **50** |

Same consumer, same topic, same envelope shape. The only variable was whether the partition was
already assigned. A `SIGKILL` test in between confirmed the writes that *did* happen survived
uncleanly killing the container, so DuckDB was never the problem.

The cause is one missing keyword argument. `build_consumer` did not set `auto_offset_reset`, so
kafka-python's default of `"latest"` applied. A topic discovered by pattern has no committed offset
for this consumer group, so `"latest"` positions it at the **end** of the partition. Everything
already on the topic is skipped, and the position is then committed past it - so the data is not
merely missed, it is unreachable. Zero lag and no errors is exactly what that looks like from
outside.

The affected traffic is the worst possible subset: a producer creates its topic by publishing to
it, and this consumer takes up to a full `metadata.max.age.ms` (30s) to notice the topic exists.
Every event in that window is dropped. On a fresh consumer group, *all* existing telemetry is.

This directly contradicts the platform's stated principle P8 - *"new producers require no code
change; consumers subscribe by pattern, topics auto-create"* - which is true of the subscription
and false of the data. `agentic-sdlc-control-plane` sets `auto_offset_reset="earliest"` explicitly
on both of its consumers. This repository did not, and the asymmetry was invisible because nothing
compared them.

## Decision

Set `auto_offset_reset="earliest"` explicitly, matching the control plane.

Explicit rather than relying on any default, including a favourable one. The value a client library
picks when you say nothing is not a decision this repository has made, and this is the second time
in this platform that an unstated default has been the defect.

## Consequences

A new producer's telemetry is ingested from its first event, including whatever accumulated before
the topic was discovered. Pattern subscription now delivers what P8 claims.

On a genuinely fresh consumer group, the consumer will read all retained history on every matching
topic rather than starting from now. That is the correct behaviour here - drift detection compares
a trailing seven-day reference window, so history is the input, not noise - but it is a real change
for anyone who deploys against a broker with a long retention and expects a quiet start.

The regression test asserts the setting rather than the behaviour, because reproducing the
behaviour needs a live broker and a race against topic discovery. That is a weaker test than the
defect deserves, and the honest reading is that it guards against the setting being removed rather
than proving the consumer reads from the beginning. The behavioural evidence is the table above,
run against a real broker.

The wider point is about what "no errors and no lag" means. Every signal available from outside the
consumer said the telemetry had been processed: offsets advanced, lag was zero, the logs were
clean. All of that was true and none of it meant the data had been read. A consumer that skips
messages is indistinguishable from one that processed them, from the outside - which is why the
check that found this compared *rows written* against *events published*, and not consumer-group
state against itself.
