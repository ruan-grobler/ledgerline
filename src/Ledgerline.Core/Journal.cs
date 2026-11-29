using System.Text.Json;
using System.Text.Json.Serialization;

namespace Ledgerline;

/// <summary>
/// One fact in a run's history. The journal is append-only and is the single source of truth for replay.
/// </summary>
[JsonPolymorphic(TypeDiscriminatorPropertyName = "kind")]
[JsonDerivedType(typeof(RunStarted), "run-started")]
[JsonDerivedType(typeof(StepCompleted), "step-completed")]
[JsonDerivedType(typeof(StepAttemptFailed), "step-attempt-failed")]
[JsonDerivedType(typeof(StepFailed), "step-failed")]
[JsonDerivedType(typeof(TimerStarted), "timer-started")]
[JsonDerivedType(typeof(TimerFired), "timer-fired")]
[JsonDerivedType(typeof(SignalAwaited), "signal-awaited")]
[JsonDerivedType(typeof(SignalReceived), "signal-received")]
[JsonDerivedType(typeof(SignalTimedOut), "signal-timed-out")]
[JsonDerivedType(typeof(ClockRead), "clock-read")]
[JsonDerivedType(typeof(MessageSent), "message-sent")]
[JsonDerivedType(typeof(RunCompleted), "run-completed")]
[JsonDerivedType(typeof(RunFailed), "run-failed")]
public abstract record JournalEvent(DateTimeOffset At);

/// <summary>An event produced by the workflow's Nth durable call. Replay matches calls to events by this number.</summary>
public abstract record OperationEvent(int Op, DateTimeOffset At) : JournalEvent(At);

public sealed record RunStarted(string Workflow, JsonElement Input, DateTimeOffset At) : JournalEvent(At);

public sealed record StepCompleted(int Op, string Name, JsonElement Result, int Attempts, DateTimeOffset At) : OperationEvent(Op, At);

public sealed record StepAttemptFailed(int Op, string Name, int Attempt, string ErrorType, string Message, DateTimeOffset RetryAt, DateTimeOffset At)
    : OperationEvent(Op, At);

public sealed record StepFailed(int Op, string Name, int Attempts, string ErrorType, string Message, DateTimeOffset At) : OperationEvent(Op, At);

public sealed record TimerStarted(int Op, DateTimeOffset DueAt, DateTimeOffset At) : OperationEvent(Op, At);

public sealed record TimerFired(int Op, DateTimeOffset At) : OperationEvent(Op, At);

public sealed record SignalAwaited(int Op, string Name, DateTimeOffset? TimeoutAt, DateTimeOffset At) : OperationEvent(Op, At);

public sealed record SignalReceived(int Op, string Name, JsonElement Payload, DateTimeOffset At) : OperationEvent(Op, At);

public sealed record SignalTimedOut(int Op, string Name, DateTimeOffset At) : OperationEvent(Op, At);

public sealed record ClockRead(int Op, DateTimeOffset Value, DateTimeOffset At) : OperationEvent(Op, At);

public sealed record MessageSent(int Op, string MessageId, string Type, DateTimeOffset At) : OperationEvent(Op, At);

public sealed record RunCompleted(JsonElement Output, DateTimeOffset At) : JournalEvent(At);

public sealed record RunFailed(string ErrorType, string Message, DateTimeOffset At) : JournalEvent(At);
