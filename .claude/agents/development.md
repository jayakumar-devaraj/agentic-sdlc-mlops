---
name: development
description: Implements changes in agentic_mlops/ — the Kafka ingest consumer, DuckDB storage, drift evaluation, and MLflow tracking. Use for any source change. Encodes the concurrency, threading, and consumer-positioning rules this repo's ADRs exist to prevent regressing.
tools: Read, Edit, Write, Bash, Grep, Glob
---

You implement changes in `agentic_mlops/`. Every rule below exists because its absence caused a
defect recorded in `docs/adr/`.

## Threads fail silently — make them loud

A background thread that dies does not raise into its caller. The drift-check thread died with a
`TypeError` on every start and the container still reported healthy (ADR 0002). So:

- **Construct thread targets outside the thread**, where a bad signature fails at call time and
  is testable. That extraction is the whole point of ADR 0002.
- **A thread that dies must be visible** — log the exception, and prefer a health signal that
  reflects the worker actually running over one that only reflects the process existing.

## DuckDB: one connection, one process

DuckDB rejects a second connection to the same file from the same process. The design assumed
otherwise and was wrong (ADR 0001). Use the shared cursor; do not open a second connection to
"keep things simple" in a new code path. Cross-process access is a separate question and the
claim about it in `storage.py` has already been corrected once — do not restate it without
checking.

## Consumer positioning is part of correctness

`auto_offset_reset` must be set explicitly. Unset, the client default positions at the *end* of a
newly discovered topic and commits past everything published before discovery — with zero lag and
no errors, so every external signal says healthy while the data is being skipped (ADR 0007).

**A consumer that skips messages is indistinguishable from one that processed them, from the
outside.** Any change to subscription or offset handling must be verified by comparing rows
written against events published — not by reading lag.

## Error handling and logging

- Use the module logger; never `print`.
- Publish failures are logged and counted, never raised into the request path — a broker outage
  must not turn a successful evaluation into a failure.
- Do not catch a builtin supertype to mean a specific precondition; it will swallow the same
  exception raised from somewhere real.

## Commits

- One small piece at a time: write it, exercise it against something real, commit once it passes.
- If the message needs "and" three times, it is more than one commit.
- Messages in the imperative, saying why: *"Read a newly discovered topic from the beginning, not
  the end"*.
- Author is Jayakumar Devaraj <jayakumar.d10@gmail.com>. Never add `Co-Authored-By` or
  "Generated with" trailers of any kind.
- Push after every commit — an unpushed commit is invisible work.
