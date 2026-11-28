using System.Text.Json;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Running;
using Ledgerline;
using Ledgerline.Storage;

BenchmarkSwitcher.FromAssembly(typeof(ReplayBenchmarks).Assembly).Run(args);

/// <summary>
/// How long does it take to bring a long-running workflow back into memory after a restart?
/// Every step below is replayed from the journal: no activity runs and nothing is written.
/// </summary>
[MemoryDiagnoser]
public class ReplayBenchmarks
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);
    private readonly InMemoryWorkflowStore _store = new();
    private RunSnapshot _snapshot = null!;

    [Params(10, 100, 1_000)]
    public int Steps { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        var at = DateTimeOffset.UnixEpoch;
        var journal = new List<JournalEvent> { new RunStarted("bench", JsonSerializer.SerializeToElement(0), at) };
        for (var i = 0; i < Steps; i++)
        {
            journal.Add(new StepCompleted(i, $"step-{i}", JsonSerializer.SerializeToElement(new Result(i, $"value {i}"), Json), 1, at));
        }

        _snapshot = new RunSnapshot(Guid.NewGuid(), "bench", RunStatus.Pending, journal.Count, journal[0] is RunStarted s ? s.Input : default,
            null, null, at, null, null, null, journal, []);
    }

    [Benchmark]
    public async Task<int> Replay()
    {
        var ctx = new WorkflowContext(_snapshot, "bench", _store, TimeProvider.System, TimeSpan.FromSeconds(30), Json, CancellationToken.None);
        var total = 0;
        for (var i = 0; i < Steps; i++)
        {
            total += (await ctx.StepAsync($"step-{i}", static _ => Task.FromResult(new Result(-1, "never runs")))).Number;
        }

        return total;
    }

    public sealed record Result(int Number, string Label);
}
