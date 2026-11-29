# Ledgerline

**Durable workflows for business process automation, in C# on .NET 10.**

Ledgerline runs long business processes, such as chasing a missed caller or getting an invoice approved, that
take hours or days, survive crashes and restarts, never send the same text or email twice, and record how much
manual work each run saved.

[![CI](https://github.com/ruan-grobler/ledgerline/actions/workflows/ci.yml/badge.svg)](https://github.com/ruan-grobler/ledgerline/actions/workflows/ci.yml)
![.NET 10](https://img.shields.io/badge/.NET-10-512BD4?logo=dotnet&logoColor=white)
![C#](https://img.shields.io/badge/C%23-latest-512BD4?logo=dotnet&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)

## Results

Measured on one run of the test suite. Crashes are injected at random, both before a write reaches the database
and after it lands but before the worker hears back.

| Test | Runs | Workers | Crashes injected | Runs lost | Texts queued / delivered | Customers texted twice |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Chaos, in-memory store | 300 | 4 | 442 | **0** | 584 / 584 | **0** |
| Chaos, real PostgreSQL 17 | 200 | 4 | 280 | **0** | 382 / 382 | **0** |

In the Postgres run, the outbox redelivered 53 texts after a crash, and the receiver dropped all 53 by message id,
which is exactly how the design is meant to behave. Crash counts vary slightly between runs because four workers
race each other on real threads.

- **53 tests pass**: engine behaviour, both sample workflows, a store contract run against the in-memory store and a
  real PostgreSQL in Docker, the source generator, the analyzer, and the HTTP API with its background worker.
- **Replay is cheap**: bringing a workflow back after a restart costs about 0.3 µs per completed step
  (BenchmarkDotNet, Apple silicon laptop, 1,000 steps in 319 µs).

## The problem it solves

Most small-business automations are a chain of "do this, wait, then do that". A missed call needs a text now, a
follow-up in two hours, and a stop if the caller opts out. An invoice needs a PO check, a person's approval, an
escalation if they go quiet, then a payment. Written as plain scripts or scheduled jobs, these break in the same
ways every time:

- A server restart in the middle loses the run, or the half-finished work.
- A retry after a timeout sends the customer the same text twice.
- Nobody can say what the automation actually saved.

## How it works

**A workflow is an ordinary `async` method.** No state machines, no YAML.

```csharp
[Workflow("missed-call-recovery", MinutesSavedPerRun = 6)]
public sealed class MissedCallRecovery(IOptOutRegistry optOuts, BusinessHours hours) : IWorkflow<MissedCall, RecoveryOutcome>
{
    public async Task<RecoveryOutcome> RunAsync(WorkflowContext ctx, MissedCall call)
    {
        if (await ctx.StepAsync("check-opt-out", ct => optOuts.HasOptedOutAsync(call.CallerNumber, ct)))
        {
            return new RecoveryOutcome(RecoveryResult.OptedOut, 0, ctx.UtcNow);
        }

        if (hours.NextOpening(ctx.UtcNow) is { } opening)
        {
            await ctx.DelayUntilAsync(opening);              // durable: survives restarts
        }

        await ctx.SendAsync(new SendSms(call.CallerNumber, "Sorry we missed your call..."));   // exactly-once via the outbox
        var reply = await ctx.WaitForSignalAsync<CallerReply>("caller-replied", TimeSpan.FromHours(2));
        ...
    }
}
```

**Journal replay.** Every `ctx` call is a numbered operation. The first time it runs, its outcome is appended to the
run's journal. After a crash, a timer or a signal, the method runs again from the top, and each recorded operation
returns its stored result instead of running again. Only the unfinished work runs.

**Suspension without exceptions.** When a workflow has to wait, the context commits what it has and hands the
workflow a task that never completes, and the worker stops awaiting it. Nothing is thrown, so a `try/catch` in
workflow code cannot accidentally swallow a suspension.

**Exactly-once side effects.** Activities are at-least-once, like any real system. Side effects go through a
transactional outbox: the message is written in the same database transaction as the journal event, and carries a
deterministic id (`runId:operation`) that the receiver uses to drop repeats.

**Many workers, no double processing.** Workers lease runs with `FOR UPDATE SKIP LOCKED`, so they never block each
other. Every append checks the run's version and the lease owner in one statement, so a worker that stalled and
lost its lease cannot write over the worker that took over.

**No lost wake-ups.** If a reply arrives while a worker is about to suspend the run waiting for that reply, the
append notices the waiting signal under the same row lock and keeps the run runnable.

**Durable retries.** A failing step is retried with exponential back-off, and the back-off itself is a durable
timer, so a retry scheduled for later is not lost if the worker restarts. `PermanentFailureException` skips retries.
A step that fails for good raises `StepFailedException` in the workflow, rebuilt from the journal on replay, so
compensation logic (a saga) is deterministic. See [`InvoiceApproval`](samples/Ledgerline.Samples/InvoiceApproval.cs).

**Determinism checks at compile time.** A Roslyn analyzer flags `DateTime.UtcNow`, `Guid.NewGuid`, `new Random()`,
`Task.Delay` and friends inside workflow classes, and tells you the replacement (`ctx.UtcNow`, `ctx.NewGuid()`,
`ctx.DelayAsync`). Code inside a `ctx.StepAsync` lambda is exempt, because activity results are journaled. If you
deploy code that no longer matches a run's journal, the run fails with a clear `NonDeterminismException` instead of
silently doing the wrong thing.

**No reflection to register workflows.** An incremental source generator finds every `[Workflow]` class and emits
registration with a direct constructor call, plus a typed client method per workflow:

```csharp
services.AddLedgerline(b => b.AddGeneratedWorkflows().UsePostgres(connectionString));

await client.StartMissedCallRecoveryAsync(call, idempotencyKey: callSid);   // generated, type-checked
```

**Impact ledger.** Each workflow declares the minutes of manual work a run replaces. Completed runs are logged, and
`GET /impact` reports hours saved and their value at your hourly rate.

## Projects

| Project | What it holds |
| --- | --- |
| [`Ledgerline.Core`](src/Ledgerline.Core) | `WorkflowContext` and the replay engine, journal events, store contract, in-memory store, worker, outbox dispatcher, hosting, OpenTelemetry traces and metrics |
| [`Ledgerline.Generators`](src/Ledgerline.Generators) | Incremental source generator and the `LL0001` / `LL0002` analyzer |
| [`Ledgerline.Postgres`](src/Ledgerline.Postgres) | PostgreSQL store: `SKIP LOCKED` leases, versioned appends, binary `COPY` for journal writes |
| [`Ledgerline.Api`](src/Ledgerline.Api) | Minimal API with OpenAPI, health checks and OTLP export |
| [`Ledgerline.Samples`](samples/Ledgerline.Samples) | Missed-call recovery and invoice approval, with fake back-ends |
| [`tests`](tests/Ledgerline.Tests) | xUnit v3, fake time, Testcontainers, the chaos test |
| [`bench`](bench/Ledgerline.Benchmarks) | BenchmarkDotNet replay benchmarks |

## C# and .NET features used

Primary constructors, records and `required` members, collection expressions, pattern matching over a sealed
journal hierarchy, the C# 13 `Lock` type, `TimeProvider` everywhere (so a two-day approval flow runs in a test in
milliseconds), `Guid.CreateVersion7`, `Parallel.ForAsync`, `Span<T>` and `stackalloc` for deterministic GUIDs,
System.Text.Json polymorphism, `ActivitySource` and `Meter`, incremental generators with value-equality models,
operation-based Roslyn analyzers, central package management and warnings as errors.

## Run it

```bash
dotnet test                        # all 53 tests; the Postgres ones need Docker
docker compose up -d               # PostgreSQL on localhost:5432
dotnet run --project src/Ledgerline.Api
```

Without a connection string the API uses the in-memory store. Then:

```bash
curl -X POST localhost:5000/workflows/missed-call-recovery/runs \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: call-001' \
  -d '{"callerNumber":"+27820000001","business":"Harbour Dental","bookingLink":"https://book.example"}'
```

`GET /runs/{id}` shows the run and its full journal, `POST /runs/{id}/signals/caller-replied` delivers a reply,
`GET /impact` shows the hours saved, and `/openapi/v1.json` describes the rest.

## Limits

- Workflow code must be deterministic. The analyzer catches the common mistakes, not all of them.
- Changing a running workflow's steps fails its in-flight runs on purpose. Versioned workflows are not built yet.
- JSON uses reflection-based System.Text.Json, so the library is not trim or Native AOT safe yet.
- The sample back-ends (SMS, finance system) are fakes. All names and numbers in this repo are fictional.

## License

MIT
