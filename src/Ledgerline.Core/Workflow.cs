namespace Ledgerline;

/// <summary>
/// Marks a class as a durable workflow. The Ledgerline source generator registers every marked class
/// and emits a typed client method for it, so no reflection is used at run time.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
public sealed class WorkflowAttribute(string name) : Attribute
{
    /// <summary>The stable name runs are stored under. Changing it orphans existing runs.</summary>
    public string Name { get; } = name;

    /// <summary>Minutes of manual work one completed run replaces. Feeds the impact ledger.</summary>
    public double MinutesSavedPerRun { get; init; }
}

/// <summary>
/// A durable workflow. <see cref="RunAsync"/> is replayed from the top after every crash, restart or wake-up,
/// so it must be deterministic: all I/O goes through <see cref="WorkflowContext"/>.
/// </summary>
public interface IWorkflow<TInput, TOutput>
{
    Task<TOutput> RunAsync(WorkflowContext ctx, TInput input);
}

/// <summary>The outcome of waiting for a signal: either it arrived, or the wait timed out.</summary>
public readonly record struct Signal<T>(bool Received, T? Value);

/// <summary>Retry, back-off and timeout settings for one step.</summary>
public sealed record StepOptions
{
    public static StepOptions Default { get; } = new();

    public int MaxAttempts { get; init; } = 3;

    public TimeSpan InitialBackoff { get; init; } = TimeSpan.FromSeconds(2);

    public double BackoffMultiplier { get; init; } = 2;

    public TimeSpan MaxBackoff { get; init; } = TimeSpan.FromMinutes(5);

    public TimeSpan? Timeout { get; init; }

    /// <summary>Exponential back-off for the given failed attempt (1-based), capped at <see cref="MaxBackoff"/>.</summary>
    public TimeSpan BackoffFor(int failedAttempt)
    {
        var factor = Math.Pow(BackoffMultiplier, Math.Max(0, failedAttempt - 1));
        var ticks = Math.Min(InitialBackoff.Ticks * factor, MaxBackoff.Ticks);
        return TimeSpan.FromTicks((long)ticks);
    }
}

/// <summary>
/// What an activity knows about the step it runs in. <c>IdempotencyKey</c> is stable across retries and replays:
/// pass it to external APIs that accept one.
/// </summary>
public readonly record struct StepContext(Guid RunId, int Operation, int Attempt, string IdempotencyKey);
