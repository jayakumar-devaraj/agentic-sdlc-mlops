# 0002: Extract Thread construction into its own testable function

Date: 2026-07-26
Status: Accepted

## Context

`run_drift_check_loop`'s `stop_event` parameter is keyword-only. The original `run()` constructed
its background `Thread` with `args=(db_path, stop_event)`, passing `stop_event` positionally - an
immediate `TypeError` on every container start. Threads do not propagate exceptions to the caller
by default, so this failure was completely silent: the container looked healthy while the
drift-check thread was dead from the first second. It was only found by inspecting real container
logs after a live Docker Compose run, not by any unit test - the existing tests only covered
`ingest_envelope`, never the thread-construction call site itself.

A first attempted regression test also missed the bug initially: it constructed its own `Thread`
directly with the *correct* arguments, which passed regardless of whether the real code was fixed,
because it never exercised the actual vulnerable call site in `run()`.

## Decision

Extract the `Thread` construction into `start_drift_check_thread(main_conn, stop_event)`, called by
both `run()` and the test. The regression test calls this function directly (not a hand-rolled
`Thread`) and uses `threading.excepthook` to capture the otherwise-silent exception, so a real
regression is actually caught rather than tested around.

## Consequences

- Any future change to how the drift-check thread is started must go through this one function,
  keeping the tested code path and the real code path identical by construction.
- Established a general pattern worth reusing for any future background-thread construction: don't
  trust a test that reimplements the call site instead of invoking the real one.
