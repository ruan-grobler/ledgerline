using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Security.Cryptography;
using System.Text.Json;
using Ledgerline.Storage;

namespace Ledgerline;

/// <summary>
/// The workflow's only door to the outside world. Every call here is a numbered durable operation:
/// the first time it runs it is recorded in the journal, and on replay the recorded outcome is returned instead.
/// </summary>
/// <remarks>
/// When the workflow must wait (a timer, a retry back-off or a signal), the context commits what it has,
/// completes <see cref="Halted"/>, and hands the workflow a task that never finishes. The runner stops
/// awaiting the workflow at that point. Nothing is thrown, so a user <c>try/catch</c> cannot swallow a suspension.
/// </remarks>
[SuppressMessage("Reliability", "CA1001", Justification = "SemaphoreSlim needs disposing only when its wait handle is used, which it never is here.")]
public sealed class WorkflowContext
{
    private readonly IWorkflowStore _store;
    private readonly TimeProvider _time;
    private readonly TimeSpan _leaseDuration;
    private readonly JsonSerializerOptions _json;
    private readonly string _workerId;
    private readonly Dictionary<int, List<OperationEvent>> _history = [];
    private readonly List<PendingSignal> _availableSignals;
    private readonly int _lastRecordedOp;

    private readonly Lock _sync = new();
    private readonly SemaphoreSlim _commitGate = new(1, 1);
    private readonly List<JournalEvent> _pending = [];
    private readonly List<OutboxMessage> _outbox = [];
    private readonly List<long> _consumedSignals = [];
    private readonly TaskCompletionSource<Halt> _halt = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private int _nextOp;
    private int _version;
    private bool _frozen;

    internal WorkflowContext(
        RunSnapshot run,
        string workerId,
        IWorkflowStore store,
        TimeProvider time,
        TimeSpan leaseDuration,
        JsonSerializerOptions json,
        CancellationToken shutdown)
    {
        RunId = run.RunId;
        WorkflowName = run.Workflow;
        CancellationToken = shutdown;
        _workerId = workerId;
        _store = store;
        _time = time;
        _leaseDuration = leaseDuration;
        _json = json;
        _version = run.Version;
        _availableSignals = [.. run.PendingSignals.OrderBy(s => s.Id)];
        _lastRecordedOp = -1;

        foreach (var e in run.Journal.OfType<OperationEvent>())
        {
            if (!_history.TryGetValue(e.Op, out var list))
            {
                _history[e.Op] = list = [];
            }

            list.Add(e);
            _lastRecordedOp = Math.Max(_lastRecordedOp, e.Op);
        }
    }

    public Guid RunId { get; }

    public string WorkflowName { get; }

    /// <summary>Cancelled when the worker shuts down. Activities should honour it.</summary>
    public CancellationToken CancellationToken { get; }

    /// <summary>True while the workflow is re-running operations that are already in the journal.</summary>
    public bool IsReplaying => Volatile.Read(ref _nextOp) <= _lastRecordedOp;

    internal Task<Halt> Halted => _halt.Task;

    private DateTimeOffset Now => _time.GetUtcNow();

    /// <summary>The current time, recorded once and replayed, so the workflow sees the same value every time.</summary>
    public DateTimeOffset UtcNow
    {
        get
        {
            var op = NextOp();
            var history = HistoryFor(op);
            if (history.Count == 0)
            {
                var now = Now;
                Record(new ClockRead(op, now, now));
                return now;
            }

            if (history[0] is ClockRead read)
            {
                return read.Value;
            }

            Diverge(op, $"expected a clock read, journal has {Describe(history[0])}");
            return Now;
        }
    }

    /// <summary>A GUID derived from the run and the operation number: random-looking, but identical on replay.</summary>
    public Guid NewGuid()
    {
        var op = NextOp();
        Span<byte> seed = stackalloc byte[20];
        RunId.TryWriteBytes(seed);
        BitConverter.TryWriteBytes(seed[16..], op);
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(seed, hash);
        hash[7] = (byte)((hash[7] & 0x0F) | 0x80); // version 8: custom
        hash[8] = (byte)((hash[8] & 0x3F) | 0x80); // RFC 4122 variant
        return new Guid(hash[..16]);
    }

    /// <summary>Runs an activity once and records its result. Failures are retried with durable back-off.</summary>
    public Task<T> StepAsync<T>(string name, Func<StepContext, CancellationToken, Task<T>> activity, StepOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(activity);
        return RunStepAsync(NextOp(), name, activity, options ?? StepOptions.Default);
    }

    /// <inheritdoc cref="StepAsync{T}(string, Func{StepContext, CancellationToken, Task{T}}, StepOptions?)"/>
    public Task<T> StepAsync<T>(string name, Func<CancellationToken, Task<T>> activity, StepOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(activity);
        return StepAsync(name, (_, ct) => activity(ct), options);
    }

    /// <summary>Waits for a duration. The timer survives restarts: a worker that comes back later picks up where it left off.</summary>
    public Task DelayAsync(TimeSpan duration)
    {
        var op = NextOp();
        return RunTimerAsync(op, () => Now + duration);
    }

    /// <summary>Waits until a moment in time, for example the end of quiet hours.</summary>
    public Task DelayUntilAsync(DateTimeOffset dueAt)
    {
        var op = NextOp();
        return RunTimerAsync(op, () => dueAt);
    }

    /// <summary>Waits for an external signal, such as a reply or an approval, optionally with a timeout.</summary>
    public Task<Signal<T>> WaitForSignalAsync<T>(string name, TimeSpan? timeout = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return RunSignalWaitAsync<T>(NextOp(), name, timeout);
    }

    /// <summary>
    /// Queues a side effect in the transactional outbox. It is written in the same commit as the journal,
    /// so it is sent at least once and never lost, and it carries a stable id so receivers can drop repeats.
    /// </summary>
    public Task SendAsync<T>(T message)
        where T : notnull
    {
        return RunSendAsync(NextOp(), message);
    }

    internal async Task<bool> CompleteAsync(JsonElement output, double minutesSaved)
    {
        Record(new RunCompleted(output, Now));
        return await CommitAsync(RunTransition.Complete(output, minutesSaved)).ConfigureAwait(false);
    }

    internal async Task<bool> FailAsync(Exception error, bool discardPending)
    {
        if (_halt.Task.IsCompleted && _halt.Task.Result is not Halt.Diverged)
        {
            return false;
        }

        lock (_sync)
        {
            if (discardPending)
            {
                _pending.Clear();
                _outbox.Clear();
                _consumedSignals.Clear();
            }

            _frozen = false;
        }

        Record(new RunFailed(error.GetType().Name, error.Message, Now));
        var committed = await CommitAsync(RunTransition.Fail($"{error.GetType().Name}: {error.Message}"), ignoreHalt: true).ConfigureAwait(false);
        Freeze();
        return committed;
    }

    private async Task<T> RunStepAsync<T>(int op, string name, Func<StepContext, CancellationToken, Task<T>> activity, StepOptions options)
    {
        var history = HistoryFor(op);
        foreach (var e in history)
        {
            var recordedName = e switch
            {
                StepCompleted c => c.Name,
                StepAttemptFailed a => a.Name,
                StepFailed f => f.Name,
                _ => null,
            };
            if (recordedName != name)
            {
                return await Diverge<T>(op, $"expected step '{name}', journal has {Describe(e)}").ConfigureAwait(false);
            }
        }

        switch (history.Count > 0 ? history[^1] : null)
        {
            case StepCompleted completed:
                LedgerlineTelemetry.StepsReplayed.Add(1);
                return completed.Result.Deserialize<T>(_json)!;
            case StepFailed failed:
                throw new StepFailedException(name, failed.ErrorType, failed.Message, failed.Attempts);
            case StepAttemptFailed attemptFailed when attemptFailed.RetryAt > Now:
                return await Suspend<T>(attemptFailed.RetryAt, awaitingSignal: null).ConfigureAwait(false);
        }

        var attempt = history.Count + 1;
        using var span = LedgerlineTelemetry.Source.StartActivity($"step {name}");
        span?.SetTag("ledgerline.run_id", RunId);
        span?.SetTag("ledgerline.step", name);
        span?.SetTag("ledgerline.attempt", attempt);
        var started = Stopwatch.GetTimestamp();

        T result;
        try
        {
            using var timeout = options.Timeout is { } limit ? new CancellationTokenSource(limit, _time) : null;
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(CancellationToken, timeout?.Token ?? default);
            result = await activity(new StepContext(RunId, op, attempt, IdempotencyKey(op)), linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (CancellationToken.IsCancellationRequested)
        {
            return await Abandon<T>("worker is shutting down", null).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            span?.SetStatus(ActivityStatusCode.Error, ex.Message);
            var now = Now;
            if (ex is PermanentFailureException || attempt >= options.MaxAttempts)
            {
                Record(new StepFailed(op, name, attempt, ex.GetType().Name, ex.Message, now));
                if (!await CommitAsync().ConfigureAwait(false))
                {
                    return await Never<T>().ConfigureAwait(false);
                }

                throw new StepFailedException(name, ex.GetType().Name, ex.Message, attempt, ex);
            }

            var retryAt = now + options.BackoffFor(attempt);
            Record(new StepAttemptFailed(op, name, attempt, ex.GetType().Name, ex.Message, retryAt, now));
            return await Suspend<T>(retryAt, awaitingSignal: null).ConfigureAwait(false);
        }
        finally
        {
            LedgerlineTelemetry.StepDuration.Record(Stopwatch.GetElapsedTime(started).TotalMilliseconds, new KeyValuePair<string, object?>("step", name));
        }

        LedgerlineTelemetry.StepsExecuted.Add(1);
        Record(new StepCompleted(op, name, JsonSerializer.SerializeToElement(result, _json), attempt, Now));
        if (!await CommitAsync().ConfigureAwait(false))
        {
            return await Never<T>().ConfigureAwait(false);
        }

        return result;
    }

    private async Task RunTimerAsync(int op, Func<DateTimeOffset> dueAt)
    {
        var history = HistoryFor(op);
        if (history.FirstOrDefault(e => e is not (TimerStarted or TimerFired)) is { } unexpected)
        {
            await Diverge<bool>(op, $"expected a timer, journal has {Describe(unexpected)}").ConfigureAwait(false);
        }

        if (history.Any(e => e is TimerFired))
        {
            return;
        }

        DateTimeOffset due;
        if (history.OfType<TimerStarted>().FirstOrDefault() is { } started)
        {
            due = started.DueAt;
        }
        else
        {
            due = dueAt();
            Record(new TimerStarted(op, due, Now));
        }

        if (Now >= due)
        {
            Record(new TimerFired(op, Now));
            return;
        }

        await Suspend<bool>(due, awaitingSignal: null).ConfigureAwait(false);
    }

    private async Task<Signal<T>> RunSignalWaitAsync<T>(int op, string name, TimeSpan? timeout)
    {
        var history = HistoryFor(op);
        foreach (var e in history)
        {
            var recordedName = e switch
            {
                SignalAwaited a => a.Name,
                SignalReceived r => r.Name,
                SignalTimedOut t => t.Name,
                _ => null,
            };
            if (recordedName != name)
            {
                return await Diverge<Signal<T>>(op, $"expected to wait for signal '{name}', journal has {Describe(e)}").ConfigureAwait(false);
            }
        }

        switch (history.Count > 0 ? history[^1] : null)
        {
            case SignalReceived received:
                return new Signal<T>(true, received.Payload.Deserialize<T>(_json)!);
            case SignalTimedOut:
                return new Signal<T>(false, default);
        }

        var awaited = history.OfType<SignalAwaited>().FirstOrDefault();
        if (awaited is null)
        {
            var now = Now;
            awaited = new SignalAwaited(op, name, timeout is { } t ? now + t : null, now);
            Record(awaited);
        }

        PendingSignal? signal;
        lock (_sync)
        {
            signal = _availableSignals.Find(s => s.Name == name);
            if (signal is not null)
            {
                _availableSignals.Remove(signal);
                _consumedSignals.Add(signal.Id);
            }
        }

        if (signal is not null)
        {
            Record(new SignalReceived(op, name, signal.Payload, Now));
            return new Signal<T>(true, signal.Payload.Deserialize<T>(_json)!);
        }

        if (awaited.TimeoutAt is { } timeoutAt && Now >= timeoutAt)
        {
            Record(new SignalTimedOut(op, name, Now));
            return new Signal<T>(false, default);
        }

        return await Suspend<Signal<T>>(awaited.TimeoutAt, name).ConfigureAwait(false);
    }

    private async Task RunSendAsync<T>(int op, T message)
        where T : notnull
    {
        var history = HistoryFor(op);
        if (history.Count > 0)
        {
            if (history[0] is not MessageSent)
            {
                await Diverge<bool>(op, $"expected an outbox message, journal has {Describe(history[0])}").ConfigureAwait(false);
            }

            return;
        }

        var now = Now;
        var id = IdempotencyKey(op);
        var type = typeof(T).Name;
        lock (_sync)
        {
            if (_frozen)
            {
                return;
            }

            _outbox.Add(new OutboxMessage(id, RunId, type, JsonSerializer.SerializeToElement(message, _json), now));
        }

        Record(new MessageSent(op, id, type, now));
        if (!await CommitAsync().ConfigureAwait(false))
        {
            await Never<bool>().ConfigureAwait(false);
        }
    }

    private async Task<T> Suspend<T>(DateTimeOffset? wakeAt, string? awaitingSignal)
    {
        if (await CommitAsync(RunTransition.Suspend(wakeAt, awaitingSignal)).ConfigureAwait(false))
        {
            TryHalt(new Halt.Suspended(wakeAt, awaitingSignal));
        }

        return await Never<T>().ConfigureAwait(false);
    }

    private Task<T> Abandon<T>(string reason, Exception? error)
    {
        TryHalt(new Halt.Abandoned(reason, error));
        return Never<T>();
    }

    private Task<T> Diverge<T>(int op, string detail)
    {
        Diverge(op, detail);
        return Never<T>();
    }

    private void Diverge(int op, string detail) => TryHalt(new Halt.Diverged(new NonDeterminismException(RunId, op, detail)));

    private void TryHalt(Halt halt)
    {
        if (halt is not Halt.Diverged)
        {
            Freeze();
        }

        _halt.TrySetResult(halt);
    }

    private void Freeze()
    {
        lock (_sync)
        {
            _frozen = true;
        }
    }

    private static Task<T> Never<T>() => new TaskCompletionSource<T>().Task;

    private void Record(JournalEvent e)
    {
        lock (_sync)
        {
            if (!_frozen)
            {
                _pending.Add(e);
            }
        }
    }

    private async Task<bool> CommitAsync(RunTransition? transition = null, bool ignoreHalt = false)
    {
        await _commitGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            AppendBatch batch;
            lock (_sync)
            {
                if (_frozen || (!ignoreHalt && _halt.Task.IsCompleted))
                {
                    return false;
                }

                var now = Now;
                batch = new AppendBatch(
                    RunId,
                    _workerId,
                    _version,
                    [.. _pending],
                    [.. _outbox],
                    [.. _consumedSignals],
                    transition ?? RunTransition.Continue(now + _leaseDuration),
                    now);
            }

            try
            {
                await _store.AppendAsync(batch, CancellationToken.None).ConfigureAwait(false);
            }
            catch (ConcurrencyException ex)
            {
                TryHalt(new Halt.Abandoned("lost the run to another worker", ex));
                return false;
            }
            catch (Exception ex)
            {
                TryHalt(new Halt.Abandoned("store failure", ex));
                return false;
            }

            lock (_sync)
            {
                _version += batch.Events.Count;
                _pending.RemoveRange(0, batch.Events.Count);
                _outbox.RemoveRange(0, batch.Outbox.Count);
                _consumedSignals.RemoveRange(0, batch.ConsumedSignals.Count);
            }

            return true;
        }
        finally
        {
            _commitGate.Release();
        }
    }

    private int NextOp() => Interlocked.Increment(ref _nextOp) - 1;

    private List<OperationEvent> HistoryFor(int op) => _history.TryGetValue(op, out var list) ? list : [];

    private string IdempotencyKey(int op) => $"{RunId:N}:{op}";

    private static string Describe(OperationEvent e) => e switch
    {
        StepCompleted c => $"step '{c.Name}'",
        StepAttemptFailed a => $"step '{a.Name}'",
        StepFailed f => $"step '{f.Name}'",
        TimerStarted or TimerFired => "a timer",
        SignalAwaited s => $"a wait for signal '{s.Name}'",
        SignalReceived s => $"a wait for signal '{s.Name}'",
        SignalTimedOut s => $"a wait for signal '{s.Name}'",
        ClockRead => "a clock read",
        MessageSent m => $"an outbox message of type {m.Type}",
        _ => e.GetType().Name,
    };
}

/// <summary>Why the context stopped the workflow before it returned.</summary>
internal abstract record Halt
{
    private Halt()
    {
    }

    public sealed record Suspended(DateTimeOffset? WakeAt, string? AwaitingSignal) : Halt;

    public sealed record Abandoned(string Reason, Exception? Error) : Halt;

    public sealed record Diverged(NonDeterminismException Error) : Halt;
}
