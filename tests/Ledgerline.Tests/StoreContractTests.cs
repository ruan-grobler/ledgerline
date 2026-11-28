using System.Text.Json;
using Ledgerline.Postgres;
using Ledgerline.Storage;
using Npgsql;
using Testcontainers.PostgreSql;

namespace Ledgerline.Tests;

/// <summary>The rules every store must follow. Runs against the in-memory store and a real PostgreSQL in Docker.</summary>
public abstract class StoreContractTests
{
    private static readonly DateTimeOffset T0 = Harness.Start;

    protected abstract Task<IWorkflowStore> CreateStoreAsync();

    private static JsonElement Json(object value) => JsonSerializer.SerializeToElement(value);

    private static NewRun NewRun(string? key = null) => new(Guid.CreateVersion7(), "wf", key, Json(new { n = 1 }), T0);

    [Fact]
    public async Task Create_is_idempotent_per_workflow_and_key()
    {
        var store = await CreateStoreAsync();
        var a = await store.CreateRunAsync(NewRun("k1"));
        var b = await store.CreateRunAsync(NewRun("k1"));
        var c = await store.CreateRunAsync(NewRun("k2"));

        Assert.Equal(a.RunId, b.RunId);
        Assert.False(b.Created);
        Assert.NotEqual(a.RunId, c.RunId);
        var run = (await store.GetRunAsync(a.RunId))!;
        Assert.Equal(1, run.Version);
        Assert.IsType<RunStarted>(Assert.Single(run.Journal));
    }

    [Fact]
    public async Task A_leased_run_is_invisible_to_other_workers_until_the_lease_expires()
    {
        var store = await CreateStoreAsync();
        var run = await store.CreateRunAsync(NewRun());

        Assert.Equal([run.RunId], await store.LeaseDueRunsAsync("a", 10, T0, T0.AddSeconds(30)));
        Assert.Empty(await store.LeaseDueRunsAsync("b", 10, T0.AddSeconds(10), T0.AddSeconds(40)));
        Assert.Equal([run.RunId], await store.LeaseDueRunsAsync("b", 10, T0.AddSeconds(31), T0.AddSeconds(61)));
    }

    [Fact]
    public async Task Append_rejects_a_stale_version_and_a_lost_lease()
    {
        var store = await CreateStoreAsync();
        var run = await store.CreateRunAsync(NewRun());
        await store.LeaseDueRunsAsync("a", 1, T0, T0.AddSeconds(30));

        await store.AppendAsync(Batch(run.RunId, "a", 1, RunTransition.Continue(T0.AddSeconds(30))));
        await Assert.ThrowsAsync<ConcurrencyException>(() => store.AppendAsync(Batch(run.RunId, "a", 1, RunTransition.Continue(T0.AddSeconds(30)))));
        await Assert.ThrowsAsync<ConcurrencyException>(() => store.AppendAsync(Batch(run.RunId, "b", 2, RunTransition.Continue(T0.AddSeconds(30)))));
        Assert.Equal(2, (await store.GetRunAsync(run.RunId))!.Version);
    }

    [Fact]
    public async Task Journal_events_round_trip_with_their_types()
    {
        var store = await CreateStoreAsync();
        var run = await store.CreateRunAsync(NewRun());
        await store.LeaseDueRunsAsync("a", 1, T0, T0.AddSeconds(30));
        JournalEvent[] events =
        [
            new StepCompleted(0, "s", Json(new { ok = true }), 2, T0),
            new StepAttemptFailed(1, "t", 1, "TimeoutException", "slow", T0.AddSeconds(4), T0),
            new TimerStarted(2, T0.AddMinutes(5), T0),
            new SignalAwaited(3, "reply", null, T0),
            new MessageSent(4, "id-4", "SendSms", T0),
        ];
        await store.AppendAsync(new AppendBatch(run.RunId, "a", 1, events, [], [], RunTransition.Continue(T0.AddSeconds(30)), T0));

        var journal = (await store.GetRunAsync(run.RunId))!.Journal.Skip(1).ToList();
        Assert.Equal(events.Select(e => e.GetType()), journal.Select(e => e.GetType()));
        Assert.Equal("reply", ((SignalAwaited)journal[3]).Name);
        Assert.Equal(T0.AddMinutes(5), ((TimerStarted)journal[2]).DueAt);
    }

    [Fact]
    public async Task A_suspended_run_wakes_on_its_timer_or_on_the_signal_it_awaits()
    {
        var store = await CreateStoreAsync();
        var timer = await store.CreateRunAsync(NewRun());
        var waiter = await store.CreateRunAsync(NewRun());
        await store.LeaseDueRunsAsync("a", 10, T0, T0.AddSeconds(30));
        await store.AppendAsync(Batch(timer.RunId, "a", 1, RunTransition.Suspend(T0.AddMinutes(10), null)));
        await store.AppendAsync(Batch(waiter.RunId, "a", 1, RunTransition.Suspend(null, "approval")));

        Assert.Empty(await store.LeaseDueRunsAsync("b", 10, T0.AddMinutes(5), T0.AddMinutes(6)));
        Assert.False(await store.SendSignalAsync(Guid.NewGuid(), "approval", Json(true), T0));
        Assert.True(await store.SendSignalAsync(waiter.RunId, "other", Json(true), T0));
        Assert.Empty(await store.LeaseDueRunsAsync("b", 10, T0.AddMinutes(5), T0.AddMinutes(6)));

        Assert.True(await store.SendSignalAsync(waiter.RunId, "approval", Json(true), T0.AddMinutes(5)));
        Assert.Equal([waiter.RunId], await store.LeaseDueRunsAsync("b", 10, T0.AddMinutes(5), T0.AddMinutes(6)));
        Assert.Contains(timer.RunId, await store.LeaseDueRunsAsync("c", 10, T0.AddMinutes(10), T0.AddMinutes(11)));

        var snapshot = (await store.GetRunAsync(waiter.RunId))!;
        Assert.Equal(["other", "approval"], snapshot.PendingSignals.Select(s => s.Name));
    }

    [Fact]
    public async Task Suspending_over_a_signal_that_already_arrived_keeps_the_run_runnable()
    {
        var store = await CreateStoreAsync();
        var run = await store.CreateRunAsync(NewRun());
        await store.LeaseDueRunsAsync("a", 1, T0, T0.AddSeconds(30));
        await store.SendSignalAsync(run.RunId, "approval", Json(true), T0);
        await store.AppendAsync(Batch(run.RunId, "a", 1, RunTransition.Suspend(null, "approval")));

        Assert.Equal(RunStatus.Pending, (await store.GetRunAsync(run.RunId))!.Status);
    }

    [Fact]
    public async Task Consumed_signals_disappear_and_outbox_rows_are_written_once()
    {
        var store = await CreateStoreAsync();
        var run = await store.CreateRunAsync(NewRun());
        await store.LeaseDueRunsAsync("a", 1, T0, T0.AddSeconds(30));
        await store.SendSignalAsync(run.RunId, "approval", Json(true), T0);
        var signal = Assert.Single((await store.GetRunAsync(run.RunId))!.PendingSignals);

        var message = new OutboxMessage("m-1", run.RunId, "SendSms", Json(new { to = "x" }), T0);
        await store.AppendAsync(new AppendBatch(run.RunId, "a", 1, [new SignalReceived(0, "approval", signal.Payload, T0)], [message, message with { }], [signal.Id], RunTransition.Continue(T0.AddSeconds(30)), T0));

        Assert.Empty((await store.GetRunAsync(run.RunId))!.PendingSignals);
        Assert.Equal(new OutboxStats(1, 0, 0), await store.GetOutboxStatsAsync());
    }

    [Fact]
    public async Task Outbox_leases_retries_and_dead_letters()
    {
        var store = await CreateStoreAsync();
        var run = await store.CreateRunAsync(NewRun());
        await store.LeaseDueRunsAsync("a", 1, T0, T0.AddSeconds(30));
        var messages = new[] { "m-1", "m-2" }.Select(id => new OutboxMessage(id, run.RunId, "SendSms", Json(id), T0)).ToArray();
        await store.AppendAsync(new AppendBatch(run.RunId, "a", 1, [], messages, [], RunTransition.Continue(T0.AddSeconds(30)), T0));

        var leased = await store.LeaseOutboxAsync("d1", 10, T0, T0.AddSeconds(30));
        Assert.Equal(2, leased.Count);
        Assert.All(leased, m => Assert.Equal(1, m.Attempts));
        Assert.Empty(await store.LeaseOutboxAsync("d2", 10, T0, T0.AddSeconds(30)));

        await store.CompleteOutboxAsync("m-1", "d1", T0);
        await store.FailOutboxAsync("m-2", "d1", "503", T0.AddSeconds(5));
        Assert.Empty(await store.LeaseOutboxAsync("d2", 10, T0.AddSeconds(4), T0.AddSeconds(34)));

        var retry = Assert.Single(await store.LeaseOutboxAsync("d2", 10, T0.AddSeconds(5), T0.AddSeconds(35)));
        Assert.Equal(("m-2", 2), (retry.Id, retry.Attempts));
        await store.FailOutboxAsync("m-2", "d2", "503", retryAt: null);
        Assert.Equal(new OutboxStats(0, 1, 1), await store.GetOutboxStatsAsync());
    }

    [Fact]
    public async Task Completing_a_run_records_its_impact_once()
    {
        var store = await CreateStoreAsync();
        var run = await store.CreateRunAsync(NewRun());
        await store.LeaseDueRunsAsync("a", 1, T0, T0.AddSeconds(30));
        await store.AppendAsync(Batch(run.RunId, "a", 1, RunTransition.Complete(Json("done"), 7.5)));

        var snapshot = (await store.GetRunAsync(run.RunId))!;
        Assert.Equal(RunStatus.Completed, snapshot.Status);
        Assert.Equal("done", snapshot.Output!.Value.GetString());
        Assert.Equal(new ImpactSummary("wf", 1, 7.5), Assert.Single(await store.GetImpactAsync()));
        Assert.Empty(await store.LeaseDueRunsAsync("b", 10, T0.AddDays(1), T0.AddDays(2)));
        Assert.Equal(new RunCount("wf", RunStatus.Completed, 1), Assert.Single(await store.GetRunCountsAsync()));
    }

    private static AppendBatch Batch(Guid runId, string worker, int version, RunTransition transition) =>
        new(runId, worker, version, [new ClockRead(version - 1, T0, T0)], [], [], transition, T0);
}

public sealed class InMemoryStoreTests : StoreContractTests
{
    protected override Task<IWorkflowStore> CreateStoreAsync() => Task.FromResult<IWorkflowStore>(new InMemoryWorkflowStore());
}

/// <summary>Starts one PostgreSQL container for the whole test run. Skips cleanly when Docker is not available.</summary>
public sealed class PostgresFixture : IAsyncLifetime
{
    private PostgreSqlContainer? _container;

    public string? ConnectionString { get; private set; }

    public string? SkipReason { get; private set; }

    public async ValueTask InitializeAsync()
    {
        try
        {
            _container = new PostgreSqlBuilder("postgres:17-alpine").Build();
            await _container.StartAsync();
            ConnectionString = _container.GetConnectionString();
        }
        catch (Exception ex) when (Environment.GetEnvironmentVariable("CI") is null)
        {
            SkipReason = $"Docker is not available: {ex.Message}";
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }

    /// <summary>A fresh, migrated store in its own schema, so tests never see each other's rows.</summary>
    public async Task<PostgresWorkflowStore> CreateStoreAsync()
    {
        Assert.SkipWhen(SkipReason is not null, SkipReason ?? string.Empty);
        var dataSource = NpgsqlDataSource.Create(ConnectionString!);
        var store = new PostgresWorkflowStore(dataSource, $"t_{Guid.NewGuid():N}");
        await store.MigrateAsync();
        return store;
    }
}

[CollectionDefinition("postgres")]
public sealed class PostgresCollection : ICollectionFixture<PostgresFixture>;

[Collection("postgres")]
public sealed class PostgresStoreTests(PostgresFixture postgres) : StoreContractTests
{
    protected override async Task<IWorkflowStore> CreateStoreAsync() => await postgres.CreateStoreAsync();
}
