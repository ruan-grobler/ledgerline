using System.Text.Json;
using Ledgerline.Hosting;
using Ledgerline.Samples;
using Ledgerline.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace Ledgerline.Tests;

/// <summary>
/// A whole engine in one object: real worker, real dispatcher, fake clock. Tests drive time explicitly,
/// so a two-day approval flow runs in milliseconds and every run is reproducible.
/// </summary>
internal sealed class Harness : IAsyncDisposable
{
    /// <summary>Monday 2 March 2026, 09:00 UTC (11:00 in Johannesburg, inside business hours).</summary>
    public static readonly DateTimeOffset Start = new(2026, 3, 2, 9, 0, 0, TimeSpan.Zero);

    private readonly ServiceProvider _provider;

    public Harness(IWorkflowStore? store = null, Action<LedgerlineBuilder>? configure = null, DateTimeOffset? start = null)
    {
        Time = new FakeTimeProvider(start ?? Start);
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(Time);
        services.AddLedgerline(builder =>
        {
            builder.Configure(o =>
            {
                o.WorkerId = "worker-1";
                o.LeaseDuration = TimeSpan.FromSeconds(30);
                o.OutboxInitialBackoff = TimeSpan.FromSeconds(5);
                o.OutboxMaxAttempts = 4;
            });
            if (store is not null)
            {
                builder.UseStore(_ => store);
            }

            if (configure is null)
            {
                builder.AddSamples();
            }
            else
            {
                configure(builder);
            }
        });
        _provider = services.BuildServiceProvider(validateScopes: true);
    }

    public FakeTimeProvider Time { get; }

    public IServiceProvider Services => _provider;

    public IWorkflowStore Store => _provider.GetRequiredService<IWorkflowStore>();

    public IWorkflowClient Client => _provider.GetRequiredService<IWorkflowClient>();

    public LedgerlineWorker Worker => _provider.GetRequiredService<LedgerlineWorker>();

    public OutboxDispatcher Dispatcher => _provider.GetRequiredService<OutboxDispatcher>();

    public FakeSmsGateway Sms => _provider.GetRequiredService<FakeSmsGateway>();

    public FakeNotifier Notifier => _provider.GetRequiredService<FakeNotifier>();

    public FakeFinanceSystem Finance => _provider.GetRequiredService<FakeFinanceSystem>();

    public InMemoryOptOutRegistry OptOuts => _provider.GetRequiredService<InMemoryOptOutRegistry>();

    /// <summary>Runs workers and the outbox until nothing more can happen at the current time.</summary>
    public async Task<List<TurnOutcome>> DrainAsync(int maxRounds = 50)
    {
        var all = new List<TurnOutcome>();
        for (var round = 0; round < maxRounds; round++)
        {
            var turns = await Worker.RunOnceAsync();
            var delivered = await Dispatcher.RunOnceAsync();
            all.AddRange(turns);
            if (turns.Count == 0 && delivered == 0)
            {
                return all;
            }
        }

        throw new InvalidOperationException($"Still busy after {maxRounds} rounds.");
    }

    /// <summary>Moves the clock forward and drains.</summary>
    public async Task<List<TurnOutcome>> AdvanceAsync(TimeSpan by)
    {
        Time.Advance(by);
        return await DrainAsync();
    }

    public async Task<RunSnapshot> RunAsync(Guid runId) => (await Store.GetRunAsync(runId))!;

    public async Task<T> OutputAsync<T>(Guid runId)
    {
        var run = await RunAsync(runId);
        Assert.Equal(RunStatus.Completed, run.Status);
        return run.Output!.Value.Deserialize<T>(Services.GetRequiredService<Microsoft.Extensions.Options.IOptions<LedgerlineOptions>>().Value.Json)!;
    }

    public ValueTask DisposeAsync() => _provider.DisposeAsync();
}
