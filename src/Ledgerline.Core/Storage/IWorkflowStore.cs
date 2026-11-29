using System.Text.Json;

namespace Ledgerline.Storage;

public enum RunStatus
{
    /// <summary>Ready to run as soon as a worker leases it.</summary>
    Pending,

    /// <summary>Waiting for a timer, a retry or a signal.</summary>
    Suspended,

    Completed,

    Failed,
}

public sealed record NewRun(Guid RunId, string Workflow, string? IdempotencyKey, JsonElement Input, DateTimeOffset CreatedAt);

public sealed record StartResult(Guid RunId, bool Created);

public sealed record PendingSignal(long Id, string Name, JsonElement Payload, DateTimeOffset ReceivedAt);

public sealed record RunSnapshot(
    Guid RunId,
    string Workflow,
    RunStatus Status,
    int Version,
    JsonElement Input,
    JsonElement? Output,
    string? Error,
    DateTimeOffset CreatedAt,
    DateTimeOffset? CompletedAt,
    DateTimeOffset? WakeAt,
    string? AwaitingSignal,
    IReadOnlyList<JournalEvent> Journal,
    IReadOnlyList<PendingSignal> PendingSignals);

/// <summary>How a run's row changes when a batch is appended.</summary>
public sealed record RunTransition(
    RunStatus Status,
    DateTimeOffset? LeaseUntil,
    DateTimeOffset? WakeAt = null,
    string? AwaitingSignal = null,
    JsonElement? Output = null,
    string? Error = null,
    double? MinutesSaved = null)
{
    /// <summary>Still running: keep the lease and push its expiry out.</summary>
    public static RunTransition Continue(DateTimeOffset leaseUntil) => new(RunStatus.Pending, leaseUntil);

    public static RunTransition Suspend(DateTimeOffset? wakeAt, string? awaitingSignal) =>
        new(RunStatus.Suspended, null, wakeAt, awaitingSignal);

    public static RunTransition Complete(JsonElement output, double minutesSaved) =>
        new(RunStatus.Completed, null, Output: output, MinutesSaved: minutesSaved);

    public static RunTransition Fail(string error) => new(RunStatus.Failed, null, Error: error);

    /// <summary>A transition that gives the lease back.</summary>
    public bool ReleasesLease => Status != RunStatus.Pending;
}

/// <summary>Everything one commit writes. A store applies it atomically or not at all.</summary>
public sealed record AppendBatch(
    Guid RunId,
    string WorkerId,
    int ExpectedVersion,
    IReadOnlyList<JournalEvent> Events,
    IReadOnlyList<OutboxMessage> Outbox,
    IReadOnlyList<long> ConsumedSignals,
    RunTransition Transition,
    DateTimeOffset At);

/// <summary>A side effect waiting to be delivered. <see cref="Id"/> is deterministic, so receivers can drop duplicates.</summary>
public sealed record OutboxMessage(string Id, Guid RunId, string Type, JsonElement Payload, DateTimeOffset CreatedAt, int Attempts = 0);

public sealed record ImpactSummary(string Workflow, int Runs, double MinutesSaved);

public sealed record RunCount(string Workflow, RunStatus Status, int Count);

/// <summary>
/// Durable state for runs, journals, signals, the outbox and the impact ledger.
/// Stores never read the clock: every time arrives as an argument, so tests can drive time.
/// </summary>
public interface IWorkflowStore
{
    /// <summary>Creates a run, or returns the existing one when the idempotency key was used before.</summary>
    Task<StartResult> CreateRunAsync(NewRun run, CancellationToken cancellationToken = default);

    Task<RunSnapshot?> GetRunAsync(Guid runId, CancellationToken cancellationToken = default);

    /// <summary>Leases runs that are due. A leased run is invisible to other workers until the lease expires.</summary>
    Task<IReadOnlyList<Guid>> LeaseDueRunsAsync(string workerId, int max, DateTimeOffset now, DateTimeOffset leaseUntil, CancellationToken cancellationToken = default);

    Task<bool> RenewLeaseAsync(Guid runId, string workerId, DateTimeOffset now, DateTimeOffset leaseUntil, CancellationToken cancellationToken = default);

    /// <summary>
    /// Appends events and outbox rows and applies the transition in one transaction.
    /// Throws <see cref="ConcurrencyException"/> if the version moved or the worker no longer holds the lease.
    /// </summary>
    Task AppendAsync(AppendBatch batch, CancellationToken cancellationToken = default);

    /// <summary>Queues a signal and wakes the run if it is waiting for that signal. False if the run is unknown or finished.</summary>
    Task<bool> SendSignalAsync(Guid runId, string name, JsonElement payload, DateTimeOffset receivedAt, CancellationToken cancellationToken = default);

    Task<IReadOnlyList<OutboxMessage>> LeaseOutboxAsync(string workerId, int max, DateTimeOffset now, DateTimeOffset leaseUntil, CancellationToken cancellationToken = default);

    Task CompleteOutboxAsync(string messageId, string workerId, DateTimeOffset dispatchedAt, CancellationToken cancellationToken = default);

    /// <summary>Records a failed delivery. A null <paramref name="retryAt"/> dead-letters the message.</summary>
    Task FailOutboxAsync(string messageId, string workerId, string error, DateTimeOffset? retryAt, CancellationToken cancellationToken = default);

    Task<IReadOnlyList<ImpactSummary>> GetImpactAsync(DateTimeOffset? since = null, CancellationToken cancellationToken = default);

    Task<IReadOnlyList<RunCount>> GetRunCountsAsync(CancellationToken cancellationToken = default);

    Task<OutboxStats> GetOutboxStatsAsync(CancellationToken cancellationToken = default);
}

public sealed record OutboxStats(int Waiting, int Dispatched, int DeadLettered);
