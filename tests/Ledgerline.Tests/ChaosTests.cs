using System.Text.Json;
using Ledgerline.Hosting;
using Ledgerline.Samples;
using Ledgerline.Storage;
using Microsoft.Extensions.DependencyInjection;

namespace Ledgerline.Tests;

/// <summary>
/// Wraps a real store and kills the caller at random moments: before a write lands, or after it lands but before
/// the caller hears back (the nastiest case). To the engine this is indistinguishable from a process dying mid-call.
/// </summary>
internal sealed class ChaosStore(IWorkflowStore inner, int seed, double crashRate) : IWorkflowStore
{
    private readonly Random _random = new(seed);
    private int _crashesBefore;
    private int _crashesAfter;

    public int CrashesBefore => Volatile.Read(ref _crashesBefore);

    public int CrashesAfter => Volatile.Read(ref _crashesAfter);

    public bool Enabled { get; set; } = true;

    public async Task AppendAsync(AppendBatch batch, CancellationToken cancellationToken = default)
    {
        await MaybeCrashAsync(() => inner.AppendAsync(batch, cancellationToken));
    }

    public async Task CompleteOutboxAsync(string messageId, string workerId, DateTimeOffset dispatchedAt, CancellationToken cancellationToken = default)
    {
        // Crash after the SMS went out but before we recorded it: the classic double-send trap.
        if (Roll() < crashRate)
        {
            Interlocked.Increment(ref _crashesAfter);
            throw new SimulatedCrashException();
        }

        await inner.CompleteOutboxAsync(messageId, workerId, dispatchedAt, cancellationToken);
    }

    public Task<StartResult> CreateRunAsync(NewRun run, CancellationToken cancellationToken = default) => inner.CreateRunAsync(run, cancellationToken);

    public Task<RunSnapshot?> GetRunAsync(Guid runId, CancellationToken cancellationToken = default) => inner.GetRunAsync(runId, cancellationToken);

    public Task<IReadOnlyList<Guid>> LeaseDueRunsAsync(string workerId, int max, DateTimeOffset now, DateTimeOffset leaseUntil, CancellationToken cancellationToken = default) =>
        inner.LeaseDueRunsAsync(workerId, max, now, leaseUntil, cancellationToken);

    public Task<bool> RenewLeaseAsync(Guid runId, string workerId, DateTimeOffset now, DateTimeOffset leaseUntil, CancellationToken cancellationToken = default) =>
        inner.RenewLeaseAsync(runId, workerId, now, leaseUntil, cancellationToken);

    public Task<bool> SendSignalAsync(Guid runId, string name, JsonElement payload, DateTimeOffset receivedAt, CancellationToken cancellationToken = default) =>
        inner.SendSignalAsync(runId, name, payload, receivedAt, cancellationToken);

    public Task<IReadOnlyList<OutboxMessage>> LeaseOutboxAsync(string workerId, int max, DateTimeOffset now, DateTimeOffset leaseUntil, CancellationToken cancellationToken = default) =>
        inner.LeaseOutboxAsync(workerId, max, now, leaseUntil, cancellationToken);

    public Task FailOutboxAsync(string messageId, string workerId, string error, DateTimeOffset? retryAt, CancellationToken cancellationToken = default) =>
        inner.FailOutboxAsync(messageId, workerId, error, retryAt, cancellationToken);

    public Task<IReadOnlyList<ImpactSummary>> GetImpactAsync(DateTimeOffset? since = null, CancellationToken cancellationToken = default) => inner.GetImpactAsync(since, cancellationToken);

    public Task<IReadOnlyList<RunCount>> GetRunCountsAsync(CancellationToken cancellationToken = default) => inner.GetRunCountsAsync(cancellationToken);

    public Task<OutboxStats> GetOutboxStatsAsync(CancellationToken cancellationToken = default) => inner.GetOutboxStatsAsync(cancellationToken);

    private async Task MaybeCrashAsync(Func<Task> write)
    {
        var roll = Roll();
        if (roll < crashRate / 2)
        {
            Interlocked.Increment(ref _crashesBefore);
            throw new SimulatedCrashException();
        }

        await write();
        if (roll < crashRate)
        {
            Interlocked.Increment(ref _crashesAfter);
            throw new SimulatedCrashException();
        }
    }

    private double Roll()
    {
        if (!Enabled)
        {
            return 1;
        }

        lock (_random)
        {
            return _random.NextDouble();
        }
    }
}

internal sealed class SimulatedCrashException() : Exception("simulated crash");

public sealed record ChaosReport(
    int Runs,
    int Workers,
    int Completed,
    int Lost,
    int CrashesBeforeWrite,
    int CrashesAfterWrite,
    int TextsQueued,
    int TextsDelivered,
    int DuplicateDeliveriesDropped,
    int CustomersTextedTwiceForOneMessage,
    int Rounds);

/// <summary>Shared by the in-memory and PostgreSQL chaos tests.</summary>
internal static class Chaos
{
    public static async Task<ChaosReport> RunAsync(IWorkflowStore store, int runs, int workers, double crashRate, int seed)
    {
        var chaos = new ChaosStore(store, seed, crashRate);
        await using var h = new Harness(chaos);
        var pool = Enumerable.Range(1, workers).Select(i => h.Worker.WithWorkerId($"worker-{i}")).ToArray();
        var random = new Random(seed);

        var ids = new List<Guid>();
        for (var i = 0; i < runs; i++)
        {
            var call = new MissedCall($"+2782{i:D7}", "Harbour Dental", "https://book.example");
            ids.Add((await h.Client.StartMissedCallRecoveryAsync(call, idempotencyKey: $"call-{i}")).RunId);
        }

        // Roughly half the callers reply at some point; the rest go silent and get the follow-up.
        var replyAt = ids.Where(_ => random.NextDouble() < 0.5).ToDictionary(id => id, _ => random.Next(0, 30));

        var rounds = 0;
        for (; rounds < 200; rounds++)
        {
            foreach (var (id, round) in replyAt.Where(r => r.Value == rounds))
            {
                await h.Client.SignalAsync(id, "caller-replied", new CallerReply("yes please"));
            }

            // Several busy cycles at this moment in time, all workers racing each other.
            for (var cycle = 0; cycle < 8; cycle++)
            {
                await Task.WhenAll(pool.Select(w => w.RunOnceAsync()));
                try
                {
                    await h.Dispatcher.RunOnceAsync();
                }
                catch (SimulatedCrashException)
                {
                    // The dispatcher died mid-batch; its leases expire and another pass picks the messages up.
                }
            }

            var counts = await store.GetRunCountsAsync();
            var outbox = await store.GetOutboxStatsAsync();
            if (counts.All(c => c.Status == RunStatus.Completed) && outbox.Waiting == 0 && rounds > 30)
            {
                break;
            }

            // Jump past every lease so crashed work is picked up, and move the business day along.
            h.Time.Advance(TimeSpan.FromHours(1));
        }

        var finalCounts = await store.GetRunCountsAsync();
        var completed = finalCounts.Where(c => c.Status == RunStatus.Completed).Sum(c => c.Count);
        var queued = 0;
        foreach (var id in ids)
        {
            queued += (await store.GetRunAsync(id))!.Journal.OfType<MessageSent>().Count();
        }

        var perCustomer = h.Sms.Accepted.Values.GroupBy(s => (s.To, s.Body)).Count(g => g.Count() > 1);
        return new ChaosReport(
            runs, workers, completed, runs - completed, chaos.CrashesBefore, chaos.CrashesAfter, queued,
            h.Sms.Accepted.Count, h.Sms.DuplicatesDropped, perCustomer, rounds);
    }
}

public sealed class ChaosTests(ITestOutputHelper output)
{
    [Fact]
    public async Task Hundreds_of_runs_on_four_crashing_workers_lose_nothing_and_double_text_nobody()
    {
        var report = await Chaos.RunAsync(new InMemoryWorkflowStore(), runs: 300, workers: 4, crashRate: 0.15, seed: 20261128);
        output.WriteLine(JsonSerializer.Serialize(report, new JsonSerializerOptions { WriteIndented = true }));

        Assert.Equal(0, report.Lost);
        Assert.Equal(report.TextsQueued, report.TextsDelivered);
        Assert.Equal(0, report.CustomersTextedTwiceForOneMessage);
        Assert.True(report.CrashesBeforeWrite > 50 && report.CrashesAfterWrite > 50, "the test must actually crash things");
    }
}

[Collection("postgres")]
public sealed class PostgresChaosTests(PostgresFixture postgres, ITestOutputHelper output)
{
    [Fact]
    public async Task The_same_chaos_against_real_postgres_loses_nothing()
    {
        var store = await postgres.CreateStoreAsync();
        var report = await Chaos.RunAsync(store, runs: 200, workers: 4, crashRate: 0.15, seed: 7);
        output.WriteLine(JsonSerializer.Serialize(report, new JsonSerializerOptions { WriteIndented = true }));

        Assert.Equal(0, report.Lost);
        Assert.Equal(report.TextsQueued, report.TextsDelivered);
        Assert.Equal(0, report.CustomersTextedTwiceForOneMessage);
    }
}
