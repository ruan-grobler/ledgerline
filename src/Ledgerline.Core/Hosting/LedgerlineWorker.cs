using Ledgerline.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Ledgerline.Hosting;

public enum TurnStatus
{
    Completed,
    Failed,
    Suspended,
    Abandoned,
}

public sealed record TurnOutcome(Guid RunId, TurnStatus Status, string? Detail = null);

/// <summary>
/// Leases due runs and replays each one until it completes, fails or has to wait.
/// Run as many workers as you like: leases and versioned appends keep them from stepping on each other.
/// </summary>
public sealed class LedgerlineWorker
{
    private readonly IWorkflowStore _store;
    private readonly WorkflowRegistry _registry;
    private readonly IServiceProvider _services;
    private readonly TimeProvider _time;
    private readonly LedgerlineOptions _options;
    private readonly ILogger _logger;

    public LedgerlineWorker(
        IWorkflowStore store,
        WorkflowRegistry registry,
        IServiceProvider services,
        TimeProvider time,
        IOptions<LedgerlineOptions> options,
        ILogger<LedgerlineWorker>? logger = null)
        : this(store, registry, services, time, options.Value, options.Value.WorkerId, logger ?? NullLogger<LedgerlineWorker>.Instance)
    {
    }

    private LedgerlineWorker(
        IWorkflowStore store,
        WorkflowRegistry registry,
        IServiceProvider services,
        TimeProvider time,
        LedgerlineOptions options,
        string workerId,
        ILogger logger)
    {
        _store = store;
        _registry = registry;
        _services = services;
        _time = time;
        _options = options;
        _logger = logger;
        WorkerId = workerId;
    }

    public string WorkerId { get; }

    /// <summary>A second worker sharing everything but its identity, for running several in one process.</summary>
    public LedgerlineWorker WithWorkerId(string workerId) =>
        new(_store, _registry, _services, _time, _options, workerId, _logger);

    /// <summary>Polls until cancelled.</summary>
    public async Task RunAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            int processed;
            try
            {
                processed = (await RunOnceAsync(stoppingToken).ConfigureAwait(false)).Count;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Worker {WorkerId} poll failed", WorkerId);
                processed = 0;
            }

            if (processed == 0)
            {
                try
                {
                    await Task.Delay(_options.PollInterval, _time, stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    /// <summary>Leases one batch of due runs and runs a turn of each.</summary>
    public async Task<IReadOnlyList<TurnOutcome>> RunOnceAsync(CancellationToken cancellationToken = default)
    {
        var now = _time.GetUtcNow();
        var leased = await _store.LeaseDueRunsAsync(WorkerId, _options.BatchSize, now, now + _options.LeaseDuration, cancellationToken).ConfigureAwait(false);
        if (leased.Count == 0)
        {
            return [];
        }

        var outcomes = new TurnOutcome[leased.Count];
        await Parallel.ForAsync(
            0,
            leased.Count,
            new ParallelOptions { MaxDegreeOfParallelism = _options.MaxConcurrency, CancellationToken = CancellationToken.None },
            async (i, _) => outcomes[i] = await RunTurnAsync(leased[i], cancellationToken).ConfigureAwait(false)).ConfigureAwait(false);
        return outcomes;
    }

    private async Task<TurnOutcome> RunTurnAsync(Guid runId, CancellationToken shutdown)
    {
        TurnOutcome outcome;
        try
        {
            var run = await _store.GetRunAsync(runId, shutdown).ConfigureAwait(false);
            outcome = run is null
                ? new TurnOutcome(runId, TurnStatus.Abandoned, "run vanished")
                : await ExecuteAsync(run, shutdown).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Treat anything unexpected like a crash: keep the lease and let it expire, so the run is retried elsewhere.
            _logger.LogWarning(ex, "Turn for run {RunId} crashed on worker {WorkerId}", runId, WorkerId);
            outcome = new TurnOutcome(runId, TurnStatus.Abandoned, ex.Message);
        }

        LedgerlineTelemetry.Turns.Add(1, new KeyValuePair<string, object?>("outcome", outcome.Status.ToString()));
        return outcome;
    }

    private async Task<TurnOutcome> ExecuteAsync(RunSnapshot run, CancellationToken shutdown)
    {
        if (!_registry.TryGet(run.Workflow, out var descriptor))
        {
            return new TurnOutcome(run.RunId, TurnStatus.Abandoned, $"workflow '{run.Workflow}' is not registered on this worker");
        }

        using var span = LedgerlineTelemetry.Source.StartActivity($"workflow {run.Workflow}");
        span?.SetTag("ledgerline.run_id", run.RunId);
        span?.SetTag("ledgerline.worker", WorkerId);

        using var heartbeat = CancellationTokenSource.CreateLinkedTokenSource(shutdown);
        var renewing = RenewLeaseAsync(run.RunId, heartbeat.Token);

        try
        {
            await using var scope = _services.CreateAsyncScope();
            var context = new WorkflowContext(run, WorkerId, _store, _time, _options.LeaseDuration, _options.Json, shutdown);
            var body = Task.Run(() => descriptor.Invoke(scope.ServiceProvider, context, run.Input, _options.Json), CancellationToken.None);

            await Task.WhenAny(body, context.Halted).ConfigureAwait(false);

            if (context.Halted.IsCompleted)
            {
                return await OnHaltAsync(run, context, await context.Halted.ConfigureAwait(false)).ConfigureAwait(false);
            }

            try
            {
                var output = await body.ConfigureAwait(false);
                return await context.CompleteAsync(output, descriptor.MinutesSavedPerRun).ConfigureAwait(false)
                    ? new TurnOutcome(run.RunId, TurnStatus.Completed)
                    : await OnHaltAsync(run, context, await context.Halted.ConfigureAwait(false)).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !shutdown.IsCancellationRequested)
            {
                if (context.Halted.IsCompleted)
                {
                    return await OnHaltAsync(run, context, await context.Halted.ConfigureAwait(false)).ConfigureAwait(false);
                }

                _logger.LogWarning(ex, "Run {RunId} ({Workflow}) failed", run.RunId, run.Workflow);
                return await context.FailAsync(ex, discardPending: false).ConfigureAwait(false)
                    ? new TurnOutcome(run.RunId, TurnStatus.Failed, ex.Message)
                    : new TurnOutcome(run.RunId, TurnStatus.Abandoned, "could not record the failure");
            }
        }
        finally
        {
            await heartbeat.CancelAsync().ConfigureAwait(false);
            await renewing.ConfigureAwait(false);
        }
    }

    private async Task<TurnOutcome> OnHaltAsync(RunSnapshot run, WorkflowContext context, Halt halt)
    {
        switch (halt)
        {
            case Halt.Suspended s:
                return new TurnOutcome(run.RunId, TurnStatus.Suspended, s.AwaitingSignal is { } signal ? $"waiting for '{signal}'" : $"until {s.WakeAt:O}");
            case Halt.Diverged d:
                _logger.LogError(d.Error, "Run {RunId} diverged from its journal", run.RunId);
                return await context.FailAsync(d.Error, discardPending: true).ConfigureAwait(false)
                    ? new TurnOutcome(run.RunId, TurnStatus.Failed, d.Error.Message)
                    : new TurnOutcome(run.RunId, TurnStatus.Abandoned, "could not record the divergence");
            case Halt.Abandoned a:
                _logger.LogInformation(a.Error, "Run {RunId} abandoned by {WorkerId}: {Reason}", run.RunId, WorkerId, a.Reason);
                return new TurnOutcome(run.RunId, TurnStatus.Abandoned, a.Reason);
            default:
                throw new InvalidOperationException($"Unknown halt {halt}.");
        }
    }

    private async Task RenewLeaseAsync(Guid runId, CancellationToken cancellationToken)
    {
        var interval = _options.LeaseDuration / 3;
        try
        {
            while (true)
            {
                await Task.Delay(interval, _time, cancellationToken).ConfigureAwait(false);
                var now = _time.GetUtcNow();
                if (!await _store.RenewLeaseAsync(runId, WorkerId, now, now + _options.LeaseDuration, cancellationToken).ConfigureAwait(false))
                {
                    return;
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Lease renewal for run {RunId} failed", runId);
        }
    }
}
