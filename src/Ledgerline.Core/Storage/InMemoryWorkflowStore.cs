using System.Text.Json;

namespace Ledgerline.Storage;

/// <summary>
/// A thread-safe store held in memory, with the same contract and concurrency rules as the Postgres store.
/// Used by tests and the local demo.
/// </summary>
public sealed class InMemoryWorkflowStore : IWorkflowStore
{
    private readonly Lock _sync = new();
    private readonly Dictionary<Guid, RunRow> _runs = [];
    private readonly Dictionary<(string Workflow, string Key), Guid> _idempotency = [];
    private readonly Dictionary<string, OutboxRow> _outbox = [];
    private readonly List<(Guid RunId, string Workflow, double Minutes, DateTimeOffset At)> _impact = [];
    private long _nextSignalId;

    public Task<StartResult> CreateRunAsync(NewRun run, CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            if (run.IdempotencyKey is { } key && _idempotency.TryGetValue((run.Workflow, key), out var existing))
            {
                return Task.FromResult(new StartResult(existing, Created: false));
            }

            var row = new RunRow(run.RunId, run.Workflow, run.Input.Clone(), run.CreatedAt);
            row.Journal.Add(new RunStarted(run.Workflow, row.Input, run.CreatedAt));
            _runs.Add(run.RunId, row);
            if (run.IdempotencyKey is { } newKey)
            {
                _idempotency[(run.Workflow, newKey)] = run.RunId;
            }

            return Task.FromResult(new StartResult(run.RunId, Created: true));
        }
    }

    public Task<RunSnapshot?> GetRunAsync(Guid runId, CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            return Task.FromResult(_runs.TryGetValue(runId, out var row) ? row.ToSnapshot() : null);
        }
    }

    public Task<IReadOnlyList<Guid>> LeaseDueRunsAsync(string workerId, int max, DateTimeOffset now, DateTimeOffset leaseUntil, CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            var due = _runs.Values
                .Where(r => r.IsDue(now) && (r.LeaseUntil is null || r.LeaseUntil < now))
                .OrderBy(r => r.WakeAt ?? r.CreatedAt)
                .Take(max)
                .ToList();

            foreach (var row in due)
            {
                row.LeaseOwner = workerId;
                row.LeaseUntil = leaseUntil;
            }

            return Task.FromResult<IReadOnlyList<Guid>>(due.ConvertAll(r => r.RunId));
        }
    }

    public Task<bool> RenewLeaseAsync(Guid runId, string workerId, DateTimeOffset now, DateTimeOffset leaseUntil, CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            if (_runs.TryGetValue(runId, out var row) && row.LeaseOwner == workerId && row.LeaseUntil >= now)
            {
                row.LeaseUntil = leaseUntil;
                return Task.FromResult(true);
            }

            return Task.FromResult(false);
        }
    }

    public Task AppendAsync(AppendBatch batch, CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            if (!_runs.TryGetValue(batch.RunId, out var row))
            {
                throw new ConcurrencyException(batch.RunId, "run not found");
            }

            if (row.Journal.Count != batch.ExpectedVersion)
            {
                throw new ConcurrencyException(batch.RunId, $"expected version {batch.ExpectedVersion}, store has {row.Journal.Count}");
            }

            if (row.LeaseOwner != batch.WorkerId)
            {
                throw new ConcurrencyException(batch.RunId, $"lease is held by {row.LeaseOwner ?? "nobody"}, not {batch.WorkerId}");
            }

            row.Journal.AddRange(batch.Events);
            foreach (var message in batch.Outbox)
            {
                _outbox.TryAdd(message.Id, new OutboxRow(message with { Payload = message.Payload.Clone() }) { AvailableAt = message.CreatedAt });
            }

            var consumed = batch.ConsumedSignals.ToHashSet();
            row.Signals.RemoveAll(s => consumed.Contains(s.Id));

            var t = batch.Transition;
            row.Status = t.Status;
            row.WakeAt = t.WakeAt;
            row.AwaitingSignal = t.AwaitingSignal;
            if (t.ReleasesLease)
            {
                row.LeaseOwner = null;
                row.LeaseUntil = null;
            }
            else
            {
                row.LeaseUntil = t.LeaseUntil;
            }

            // A signal that arrived while this worker was running must not be lost by suspending over it.
            if (t.Status == RunStatus.Suspended && t.AwaitingSignal is { } awaiting && row.Signals.Exists(s => s.Name == awaiting))
            {
                row.Status = RunStatus.Pending;
            }

            if (t.Status is RunStatus.Completed or RunStatus.Failed)
            {
                row.Output = t.Output?.Clone();
                row.Error = t.Error;
                row.CompletedAt = batch.At;
                if (t.Status == RunStatus.Completed)
                {
                    _impact.Add((row.RunId, row.Workflow, t.MinutesSaved ?? 0, batch.At));
                }
            }

            return Task.CompletedTask;
        }
    }

    public Task<bool> SendSignalAsync(Guid runId, string name, JsonElement payload, DateTimeOffset receivedAt, CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            if (!_runs.TryGetValue(runId, out var row) || row.Status is RunStatus.Completed or RunStatus.Failed)
            {
                return Task.FromResult(false);
            }

            row.Signals.Add(new PendingSignal(++_nextSignalId, name, payload.Clone(), receivedAt));
            if (row.Status == RunStatus.Suspended && row.AwaitingSignal == name)
            {
                row.Status = RunStatus.Pending;
            }

            return Task.FromResult(true);
        }
    }

    public Task<IReadOnlyList<OutboxMessage>> LeaseOutboxAsync(string workerId, int max, DateTimeOffset now, DateTimeOffset leaseUntil, CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            var due = _outbox.Values
                .Where(o => o.DispatchedAt is null && !o.Dead && o.AvailableAt <= now && (o.LeaseUntil is null || o.LeaseUntil < now))
                .OrderBy(o => o.AvailableAt)
                .Take(max)
                .ToList();

            foreach (var row in due)
            {
                row.LeaseOwner = workerId;
                row.LeaseUntil = leaseUntil;
                row.Attempts++;
            }

            return Task.FromResult<IReadOnlyList<OutboxMessage>>(due.ConvertAll(o => o.Message with { Attempts = o.Attempts }));
        }
    }

    public Task CompleteOutboxAsync(string messageId, string workerId, DateTimeOffset dispatchedAt, CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            if (_outbox.TryGetValue(messageId, out var row) && row.LeaseOwner == workerId)
            {
                row.DispatchedAt = dispatchedAt;
                row.LeaseOwner = null;
                row.LeaseUntil = null;
            }

            return Task.CompletedTask;
        }
    }

    public Task FailOutboxAsync(string messageId, string workerId, string error, DateTimeOffset? retryAt, CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            if (_outbox.TryGetValue(messageId, out var row) && row.LeaseOwner == workerId)
            {
                row.LastError = error;
                row.LeaseOwner = null;
                row.LeaseUntil = null;
                if (retryAt is { } at)
                {
                    row.AvailableAt = at;
                }
                else
                {
                    row.Dead = true;
                }
            }

            return Task.CompletedTask;
        }
    }

    public Task<IReadOnlyList<ImpactSummary>> GetImpactAsync(DateTimeOffset? since = null, CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            var summary = _impact
                .Where(i => since is null || i.At >= since)
                .GroupBy(i => i.Workflow)
                .Select(g => new ImpactSummary(g.Key, g.Count(), g.Sum(i => i.Minutes)))
                .OrderBy(s => s.Workflow, StringComparer.Ordinal)
                .ToList();
            return Task.FromResult<IReadOnlyList<ImpactSummary>>(summary);
        }
    }

    public Task<IReadOnlyList<RunCount>> GetRunCountsAsync(CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            var counts = _runs.Values
                .GroupBy(r => (r.Workflow, r.Status))
                .Select(g => new RunCount(g.Key.Workflow, g.Key.Status, g.Count()))
                .OrderBy(c => c.Workflow, StringComparer.Ordinal).ThenBy(c => c.Status)
                .ToList();
            return Task.FromResult<IReadOnlyList<RunCount>>(counts);
        }
    }

    public Task<OutboxStats> GetOutboxStatsAsync(CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            var dispatched = _outbox.Values.Count(o => o.DispatchedAt is not null);
            var dead = _outbox.Values.Count(o => o.Dead);
            return Task.FromResult(new OutboxStats(_outbox.Count - dispatched - dead, dispatched, dead));
        }
    }

    private sealed class RunRow(Guid runId, string workflow, JsonElement input, DateTimeOffset createdAt)
    {
        public Guid RunId { get; } = runId;

        public string Workflow { get; } = workflow;

        public JsonElement Input { get; } = input;

        public DateTimeOffset CreatedAt { get; } = createdAt;

        public List<JournalEvent> Journal { get; } = [];

        public List<PendingSignal> Signals { get; } = [];

        public RunStatus Status { get; set; } = RunStatus.Pending;

        public DateTimeOffset? WakeAt { get; set; }

        public string? AwaitingSignal { get; set; }

        public string? LeaseOwner { get; set; }

        public DateTimeOffset? LeaseUntil { get; set; }

        public JsonElement? Output { get; set; }

        public string? Error { get; set; }

        public DateTimeOffset? CompletedAt { get; set; }

        public bool IsDue(DateTimeOffset now) =>
            Status == RunStatus.Pending || (Status == RunStatus.Suspended && WakeAt is { } wake && wake <= now);

        public RunSnapshot ToSnapshot() => new(
            RunId, Workflow, Status, Journal.Count, Input, Output, Error, CreatedAt, CompletedAt, WakeAt, AwaitingSignal,
            [.. Journal], [.. Signals]);
    }

    private sealed class OutboxRow(OutboxMessage message)
    {
        public OutboxMessage Message { get; } = message;

        public int Attempts { get; set; }

        public DateTimeOffset AvailableAt { get; set; }

        public string? LeaseOwner { get; set; }

        public DateTimeOffset? LeaseUntil { get; set; }

        public DateTimeOffset? DispatchedAt { get; set; }

        public bool Dead { get; set; }

        public string? LastError { get; set; }
    }
}
