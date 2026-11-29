using Ledgerline.Hosting;
using Ledgerline.Samples;
using Ledgerline.Storage;
using Microsoft.Extensions.DependencyInjection;

namespace Ledgerline.Tests;

/// <summary>Counts how often each activity really ran, as opposed to being replayed from the journal.</summary>
public sealed class ActivityLog
{
    private readonly Dictionary<string, int> _calls = [];

    public int this[string name]
    {
        get
        {
            lock (_calls)
            {
                return _calls.GetValueOrDefault(name);
            }
        }
    }

    public int Hit(string name)
    {
        lock (_calls)
        {
            return _calls[name] = _calls.GetValueOrDefault(name) + 1;
        }
    }
}

public sealed record Order(string Id, int Items);

/// <summary>Three steps with a durable timer in the middle, plus clock and GUID reads that must be stable across replays.</summary>
public sealed class FulfilOrder(ActivityLog log) : IWorkflow<Order, string>
{
    public async Task<string> RunAsync(WorkflowContext ctx, Order input)
    {
        var id = ctx.NewGuid();
        var startedAt = ctx.UtcNow;
        var reserved = await ctx.StepAsync("reserve", _ => Task.FromResult(log.Hit("reserve") > 0 ? input.Items : 0));
        await ctx.DelayAsync(TimeSpan.FromMinutes(30));
        var picked = await ctx.StepAsync("pick", _ => Task.FromResult(log.Hit("pick") > 0 ? reserved : 0));
        await ctx.SendAsync(new SendSms("+27820000009", $"Order {input.Id} is on its way"));
        return $"{id}|{startedAt:O}|{picked}";
    }
}

public sealed class FulfilOrderV2(ActivityLog log) : IWorkflow<Order, string>
{
    public async Task<string> RunAsync(WorkflowContext ctx, Order input)
    {
        _ = ctx.NewGuid();
        _ = ctx.UtcNow;
        await ctx.StepAsync("reserve-stock", _ => Task.FromResult(log.Hit("reserve-stock")));
        return "v2";
    }
}

public sealed class EngineTests
{
    private static Action<LedgerlineBuilder> Orders<TWorkflow>(Func<ActivityLog, TWorkflow> create)
        where TWorkflow : IWorkflow<Order, string> => builder =>
    {
        builder.Services.AddSingleton<ActivityLog>();
        builder.Services.AddSingleton<FakeSmsGateway>();
        builder.AddWorkflow<TWorkflow, Order, string>("fulfil-order", 3, sp => create(sp.GetRequiredService<ActivityLog>()));
        builder.AddOutboxHandler<SendSms, SmsHandler>();
    };

    [Fact]
    public async Task Completed_steps_are_replayed_from_the_journal_not_run_again()
    {
        await using var h = new Harness(configure: Orders(log => new FulfilOrder(log)));
        var log = h.Services.GetRequiredService<ActivityLog>();
        var run = await h.Client.StartAsync("fulfil-order", new Order("A-1", 4));

        var first = await h.DrainAsync();
        Assert.Equal(TurnStatus.Suspended, Assert.Single(first).Status);

        await h.AdvanceAsync(TimeSpan.FromMinutes(30));
        Assert.Equal(1, log["reserve"]);
        Assert.Equal(1, log["pick"]);
        Assert.Equal(RunStatus.Completed, (await h.RunAsync(run.RunId)).Status);
    }

    [Fact]
    public async Task Clock_and_guid_reads_return_the_same_values_on_replay()
    {
        await using var h = new Harness(configure: Orders(log => new FulfilOrder(log)));
        var run = await h.Client.StartAsync("fulfil-order", new Order("A-2", 1));
        await h.DrainAsync();
        await h.AdvanceAsync(TimeSpan.FromMinutes(30));

        var parts = (await h.OutputAsync<string>(run.RunId)).Split('|');
        Assert.Equal(Harness.Start, DateTimeOffset.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(8, Guid.Parse(parts[0]).Version);
    }

    [Fact]
    public async Task A_timer_does_not_fire_early_and_survives_a_worker_restart()
    {
        var store = new InMemoryWorkflowStore();
        Guid runId;
        await using (var before = new Harness(store, Orders(log => new FulfilOrder(log))))
        {
            runId = (await before.Client.StartAsync("fulfil-order", new Order("A-3", 2))).RunId;
            await before.DrainAsync();
            await before.AdvanceAsync(TimeSpan.FromMinutes(29));
            Assert.Equal(RunStatus.Suspended, (await before.RunAsync(runId)).Status);
        }

        // A new process with a new clock picks the run up from the store alone.
        await using var after = new Harness(store, Orders(log => new FulfilOrder(log)), start: Harness.Start + TimeSpan.FromMinutes(31));
        await after.DrainAsync();
        Assert.Equal(RunStatus.Completed, (await after.RunAsync(runId)).Status);
        Assert.Equal(1, after.Services.GetRequiredService<ActivityLog>()["pick"]);
        Assert.Equal(0, after.Services.GetRequiredService<ActivityLog>()["reserve"]);
    }

    [Fact]
    public async Task Deploying_incompatible_workflow_code_fails_the_run_instead_of_corrupting_it()
    {
        var store = new InMemoryWorkflowStore();
        await using var v1 = new Harness(store, Orders(log => new FulfilOrder(log)));
        var run = await v1.Client.StartAsync("fulfil-order", new Order("A-4", 1));
        await v1.DrainAsync();

        await using var v2 = new Harness(store, Orders(log => new FulfilOrderV2(log)), start: Harness.Start + TimeSpan.FromHours(1));
        var turn = Assert.Single(await v2.DrainAsync());

        Assert.Equal(TurnStatus.Failed, turn.Status);
        var snapshot = await v2.RunAsync(run.RunId);
        Assert.Equal(RunStatus.Failed, snapshot.Status);
        Assert.Contains("diverged from its journal at operation 2", snapshot.Error, StringComparison.Ordinal);
        Assert.Equal(0, v2.Services.GetRequiredService<ActivityLog>()["reserve-stock"]);
    }

    [Fact]
    public async Task A_worker_that_lost_its_lease_cannot_write()
    {
        await using var h = new Harness(configure: Orders(log => new FulfilOrder(log)));
        var run = await h.Client.StartAsync("fulfil-order", new Order("A-5", 1));
        var now = h.Time.GetUtcNow();
        Assert.Single(await h.Store.LeaseDueRunsAsync("worker-a", 10, now, now + TimeSpan.FromSeconds(30)));

        // The lease lapses and worker B takes over.
        var later = now + TimeSpan.FromSeconds(31);
        Assert.Single(await h.Store.LeaseDueRunsAsync("worker-b", 10, later, later + TimeSpan.FromSeconds(30)));

        var stale = new AppendBatch(run.RunId, "worker-a", 1, [new ClockRead(0, later, later)], [], [], RunTransition.Continue(later), later);
        await Assert.ThrowsAsync<ConcurrencyException>(() => h.Store.AppendAsync(stale));
    }

    [Fact]
    public async Task Outbox_retries_a_failing_provider_with_back_off_and_delivers_once()
    {
        await using var h = new Harness();
        h.Sms.FailNext = 2;
        await h.Client.StartMissedCallRecoveryAsync(new MissedCall("+27820000002", "Harbour Dental", "https://book.example"));
        await h.DrainAsync();
        Assert.Empty(h.Sms.Accepted);

        await h.AdvanceAsync(TimeSpan.FromSeconds(5));
        Assert.Empty(h.Sms.Accepted);
        await h.AdvanceAsync(TimeSpan.FromSeconds(10));

        Assert.Single(h.Sms.Accepted);
        Assert.Equal(3, h.Sms.Calls);
        Assert.Equal(new OutboxStats(0, 1, 0), await h.Store.GetOutboxStatsAsync());
    }

    [Fact]
    public async Task Outbox_dead_letters_a_message_after_the_last_attempt()
    {
        await using var h = new Harness();
        h.Sms.FailNext = 100;
        await h.Client.StartMissedCallRecoveryAsync(new MissedCall("+27820000003", "Harbour Dental", "https://book.example"));
        for (var i = 0; i < 6; i++)
        {
            await h.AdvanceAsync(TimeSpan.FromMinutes(1));
        }

        Assert.Equal(4, h.Sms.Calls);
        Assert.Equal(1, (await h.Store.GetOutboxStatsAsync()).DeadLettered);
    }

    [Fact]
    public async Task A_signal_that_arrives_while_the_run_is_executing_is_not_lost()
    {
        var store = new InMemoryWorkflowStore();
        await using var h = new Harness(store);
        var run = await h.Client.StartMissedCallRecoveryAsync(new MissedCall("+27820000004", "Harbour Dental", "https://book.example"));

        // Simulate the race directly against the store: the worker has leased the run and is about to
        // suspend on "caller-replied" when the reply lands.
        var now = h.Time.GetUtcNow();
        await store.LeaseDueRunsAsync("racer", 1, now, now + TimeSpan.FromSeconds(30));
        await h.Client.SignalAsync(run.RunId, "caller-replied", new CallerReply("hi"));
        await store.AppendAsync(new AppendBatch(run.RunId, "racer", 1, [], [], [], RunTransition.Suspend(null, "caller-replied"), now));

        Assert.Equal(RunStatus.Pending, (await h.RunAsync(run.RunId)).Status);
    }
}
