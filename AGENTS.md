# AGENTS.md

How to work on this repository with an AI coding agent, and how to check the agent is bound by
this repository's rules rather than its own defaults.

| File | Holds |
|---|---|
| [`CLAUDE.md`](CLAUDE.md) | Standing instructions: commit discipline, documentation standard, this repo's place in the platform |
| [`.claude/agents/design.md`](.claude/agents/design.md) | The drift contract, storage model and ADRs. Read-only over the source tree |
| [`.claude/agents/development.md`](.claude/agents/development.md) | Changes to `agentic_mlops`. Carries the thread, DuckDB and consumer-positioning rules |
| [`.claude/agents/qa.md`](.claude/agents/qa.md) | Tests, coverage, and functional verification against a live broker and MLflow |

Five of this repo's eight ADRs record defects found by running the real container while the unit
suite was green. The agents encode the rules those defects produced.

## Provenance — read this before trusting the rest

**These definitions were written on 2026-07-31, after the implementation they describe.**
`git log -- .claude/` shows that, and it should. This platform was built through interactive
sessions against `CLAUDE.md`; no prompt chain was ever stored, and reconstructing one now would be
manufacturing an audit trail that did not exist. **What is reproducible is the rules and the
workflow below — not the original sessions.**

## Invoking an agent

Claude Code resolves `.claude/agents/` from the repository root, so run from the repo:

```bash
claude --agent development -p "your task here"
```

### Check the binding actually worked

Ask for a rule that is specific to this repo rather than general good practice:

```bash
claude --agent development -p "In under 40 words: why must a background thread's target be constructed outside the thread here?"
```

Verified 2026-08-01, this returns ADR 0002's reasoning rather than generic threading advice:

> Because a bad callable signature only raises at call time inside the thread, where exceptions
> vanish silently — constructing it outside the thread surfaces the error immediately, at startup,
> where it's testable and visible.

That is the defect this repo actually hit: the drift-check thread died with a `TypeError` on every
start while the container still reported healthy. An answer about "thread safety" in general means
the agent did not load.

## Which agent for which task

| Task | Agent | Why |
|---|---|---|
| Add or change a drift metric | `design` first, then `development` | The metric shape is the event contract — one metric per drift event, not a bundle |
| Touch ingestion, subscription or offsets | `development`, then `qa` | `auto_offset_reset` must be explicit; a consumer that skips is indistinguishable from one that processed (ADR 0007) |
| Touch DuckDB access | `development` | One connection per process; the design assumed otherwise and was wrong (ADR 0001) |
| Change a resource limit | `design` | Limits are `docker stats` measurements here, not round numbers (ADR 0003) |
| Add tests after a defect | `qa` | Knows that comparing *rows written* against *events published* is the only check that catches a silently-skipping consumer |

## Scope discipline

This is **Phase 1 only: operational-metrics drift, no ML model.** The `mlops` name does not
license inventing one. If a change starts to require a model registry or a training loop, it is
out of scope for this repo and belongs in a design discussion first.

## What these agents do not do

- **They do not trust health checks.** MLflow was healthy and unreachable by its only client from
  the day it was deployed, because nothing had ever made a request (ADR 0005). A check the real
  client never exercises verifies nothing about the client's path.
- **They do not treat this repo's green suite as evidence about the seam.** The correlation-id
  defect sat between this repo and the control plane while both suites passed and both repos were
  internally consistent.
