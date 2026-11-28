# Ledgerline spec

## Goal

A durable workflow engine for business process automation, written in modern C# on .NET 10.
It runs long-lived processes (missed-call recovery, invoice approval) that survive crashes and restarts,
never send a side effect twice, and record the minutes and money each run saved.

It exists to show advanced C# in a setting a business cares about: correctness under failure and proof of impact.

## Constraints

- .NET 10 (LTS), C# latest, nullable on, warnings as errors.
- No reflection on the hot path: workflows are registered by a Roslyn source generator.
- All time comes from `TimeProvider`, so timers and retries are testable without sleeping.
- Fictional data only. No real customer names, numbers or rates.
- Postgres is the production store. An in-memory store with the same contract is used for fast tests.

## Design

**Durable execution by journal replay.** A workflow is an ordinary `async` method. Each `ctx.StepAsync` result,
timer and signal is appended to a journal. After a crash the method runs again from the top and every
recorded step returns its stored result instead of running again. Only the unfinished step runs.

**Suspension without exceptions.** When a workflow waits on a timer or signal that has not happened, the context
completes a suspension task and the runner stops awaiting the workflow. No exception is thrown, so user
`try/catch` blocks cannot swallow a suspension.

**Exactly-once side effects.** Activities are at-least-once. Side effects go through the transactional outbox:
outbox rows are written in the same transaction as the journal events, and each message carries a
deterministic id (`runId:sequence`) that receivers use to drop duplicates.

**Workers.** Many workers can run at once. Runs are leased with `FOR UPDATE SKIP LOCKED` and journal appends use
optimistic concurrency on a version number, so two workers can never both advance one run.

**Determinism checks.** A Roslyn analyzer flags `DateTime.Now`, `DateTime.UtcNow`, `Guid.NewGuid`, `Random`,
`Task.Delay` and `Thread.Sleep` inside workflow classes, and points to `ctx.UtcNow`, `ctx.NewGuid` and
`ctx.DelayAsync`.

**Impact ledger.** Each workflow declares the minutes of manual work a run replaces. Completed runs are logged,
and the API reports hours saved and their value at a configured hourly rate.

## Projects

| Project | What it holds |
| --- | --- |
| `Ledgerline.Core` | Workflow contracts, context, journal events, replay engine, store and outbox contracts, in-memory store, hosted worker, outbox dispatcher, OpenTelemetry tracing and metrics |
| `Ledgerline.Generators` | Incremental source generator (registry and typed clients) and the determinism analyzer |
| `Ledgerline.Postgres` | Npgsql store: journal, leases, outbox, impact ledger |
| `Ledgerline.Api` | Minimal API: start runs, read runs, send signals, impact report, OpenAPI |
| `Ledgerline.Samples` | Missed-call recovery and invoice approval workflows |
| `tests/*` | Unit, generator and analyzer, Postgres integration (Testcontainers), chaos test |
| `bench/Ledgerline.Benchmarks` | BenchmarkDotNet on journal replay |

## Done looks like

- `dotnet build` clean with warnings as errors.
- All tests pass locally and in GitHub Actions, including Postgres integration tests.
- Chaos test: hundreds of runs, several workers, workers killed at random. Measured result: 0 lost runs and
  0 duplicate side effects. The README reports the measured numbers, not targets.
- README explains the design in plain words, with the measured results and how to run it.
