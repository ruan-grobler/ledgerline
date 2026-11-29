namespace Ledgerline;

/// <summary>Throw from an activity to fail the step at once, without retries.</summary>
public class PermanentFailureException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>
/// Raised inside a workflow when a step has failed for good. It is rebuilt from the journal on replay,
/// so catching it to run compensation is deterministic.
/// </summary>
public sealed class StepFailedException(string step, string errorType, string reason, int attempts, Exception? inner = null)
    : Exception($"Step '{step}' failed after {attempts} attempt(s): {errorType}: {reason}", inner)
{
    public string Step { get; } = step;

    public string ErrorType { get; } = errorType;

    public string Reason { get; } = reason;

    public int Attempts { get; } = attempts;
}

/// <summary>The workflow code no longer matches its journal, usually after an incompatible deploy.</summary>
public sealed class NonDeterminismException(Guid runId, int operation, string detail)
    : Exception($"Run {runId} diverged from its journal at operation {operation}: {detail}")
{
    public Guid RunId { get; } = runId;

    public int Operation { get; } = operation;
}

/// <summary>An append lost the race: the version moved on or another worker now holds the lease.</summary>
public sealed class ConcurrencyException(Guid runId, string detail) : Exception($"Run {runId}: {detail}")
{
    public Guid RunId { get; } = runId;
}
